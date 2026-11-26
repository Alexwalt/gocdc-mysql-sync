# gocdc-mysql-sync

把 MySQL 的 binlog 变更实时同步到另一个 MySQL 实例的 Go 程序。**一个进程直连源库与目标库**，
外加一个独立的对账工具。不依赖消息队列、不经过中间服务，也不需要双方网络能互通以外的额外中间件。

```
              ┌──────────────────────── cdc-sync（单进程）────────────────────────┐
              │                                                                    │
  源库 MySQL ─┤ BinlogSyncer → 事务攒批 → 落库（幂等 + 位点） ├─ 目标库 MySQL       │
              │     │                        │                                     │
              │     └─ 本地事务缓存 ──────────┘   _cdc_applied / _cdc_progress / _cdc_ddl
              └────────────────────────────────────────────────────────────────────┘

  cdc-recon：源库直连 + 目标库直连，按主键分桶比对，差异下钻到行
```

## 特性

- **事务边界同步**：按 binlog 事务整批落库，批内原子提交；崩溃重放靠 `_cdc_applied` 幂等。
- **DDL 传播**：源库 `CREATE` / `ALTER` / `DROP` / `RENAME` / `TRUNCATE` 随位点顺序同步到目标库；
  DCL（`GRANT` / `CREATE USER`）不传播。范围外 DDL 不转发。
- **并发落库**：批内事务按行冲突分组，组间并行、组内串行；有不可判定事务时整批退化为严格串行，
  防止「后提交的旧镜像覆盖新值」。
- **大事务**：按行数/字节识别，单独成批；不会被攒批队列拖住。
- **本地事务缓存**：目标库长时间不可用、或进程重启时，已读出的事务可从本地补发，
  不依赖源库 binlog 仍保留着。
- **对账**：按主键等宽分桶算 XOR/SUM 指纹，差异桶下钻到具体行；支持定时对账与钉钉简报。
- **Web 管理台**：Web 端登记 MySQL 数据源、选择库表、创建全量/增量任务、执行结构审批、
  数据/结构对比、配置调度与限速、管理用户授权和钉钉通知。
- **可观测**：Prometheus 指标（`cdc_source_*` / `cdc_apply_*`）、健康检查、位点只前进、
  持续失败钉钉告警。
- **运行时控制**：`cdcctl` 查看状态、暂停/恢复、优雅停止、改位点（需二次确认）。

## 快速开始

### Docker Compose（推荐）

```bash
git clone https://github.com/alexwalt/gocdc-mysql-sync.git
cd gocdc-mysql-sync/deploy
cp .env.example .env
# 编辑 .env：源库/目标库地址与口令、CDC_SCHEMAS、CDC_SPOOL_DIR 等
docker compose up -d --build
```

只启动同步；需要定时对账时：

```bash
docker compose --profile recon up -d --build
```

指标与健康检查：`http://127.0.0.1:9101/metrics`、`/health`。

### 二进制

```bash
make build          # 产物在 bin/
./bin/cdc-sync      # 读环境变量启动
./bin/cdc-recon --help
```

仓库不强制 Docker：`go build ./cmd/cdcsync` 同样可用。Go 1.25+。

## 部署前提

- 源库：MySQL 5.7+ / 8.0 / 兼容 MySQL 协议的云托管实例，开启 binlog（`ROW` 格式）。
  账号需要 `SELECT`、`REPLICATION CLIENT`、`REPLICATION SLAVE`，不需要写权限。
- 目标库：MySQL 5.7+ / 8.0，账号需要对同步库与元数据库的读写权限。
- **只做增量**：历史数据必须由 `mysqldump` 导入，并用快照位点启动增量。
- 无主键表不同步；对账只支持单列整数主键。

完整步骤、权限 SQL、全量+增量衔接与故障排查见 [部署指南](部署指南-生产环境-1.0.0.md)。

## 配置

全部通过环境变量，样例见 [`deploy/.env.example`](deploy/.env.example)。分三组：

| 前缀 | 含义 |
|---|---|
| `SRC_*` | 源库连接（只读） |
| `DST_*` | 目标库连接（读写） |
| `CDC_*` | 同步范围、攒批、缓存、元数据库、告警、指标、控制接口 |

关键项：

| 变量 | 默认 | 说明 |
|---|---|---|
| `CDC_SCHEMAS` | 必填 | 库白名单，逗号分隔；源端过滤与目标端把关共用 |
| `CDC_SKIP_DDL` | `0` | 设为 `1` 保留源端结构感知与位点推进，目标端跳过 DDL |
| `CDC_TASK_ID` | `app` | 任务号，多个同步进程共用一个目标库时必须不同 |
| `CDC_ISOLATION` | `READ COMMITTED` | 必须是 RC；启动时向目标库核实 |
| `CDC_SPOOL_DIR` | `<CDC_OUT_DIR>/spool` | 本地事务缓存目录，生产建议挂卷 |
| `CDC_MAX_OPEN_CONNS` | `32` | 目标库连接池，同时是落库并发度上限 |
| `CDC_CTL_TOKEN` | 空 | 为空则控制接口不启动 |
| `CDC_DRY_RUN` | `0` | 只走流程不落库，正式接数据前必须关掉 |

## Web 管理台

`cdc-web` 提供独立的 Web 管理台，支持 Passport OIDC 或受限本地管理员登录。日常操作在浏览器完成：

1. **登记数据源**：管理员添加源库和目标库，先测试连接，再保存。支持 IP、RDS 域名和 TLS。
2. **创建复制任务**：选择两端数据源、同名库和表；支持仅全量、仅增量、全量后接增量。
3. **控制执行**：启动、暂停、恢复、停止、查看进度/位点/日志，配置读取和导入限速、目标写并发。
4. **定时调度**：支持手动、指定时间、每天、按周和固定间隔，调度时间使用北京时间。
5. **结构审批**：源端 DDL 触发结构差异审批，管理员确认 SQL 或先手工变更后继续。
6. **对比核对**：执行结构和数据对比，展示一致、不一致、仅源端、仅目标端和值不同的明细。
7. **权限与通知**：Passport 用户按只读/运维/管理员授权；完成或失败可发送钉钉群通知。

只读用户可查看任务和对比结论；运维可操作任务；管理员额外可管理数据源、用户、通知和结构审批。
页面可删除处于终止态的任务，以及数据源、对比记录、通知记录和 Passport 用户授权；执行中的对象会阻止删除。

管理台元数据默认写入 SQLite；要集中备份或多实例共享时，可把 `CDC_STORAGE_DRIVER=mysql` 和
`CDC_STORAGE_MYSQL_DSN` 指向 MySQL。切换存储不会自动复制旧数据。登录、任务、数据源、对比、
通知和授权的完整操作说明见 [Web 管理与 Passport 接入](./docs/web-management.md)。

## 对账

```bash
# 单次（差异退出码 1，执行出错退出码 2）
./bin/cdc-recon \
  --src-host 192.0.2.10 --src-user cdc_reader --src-password '<密码>' \
  --dst-host 192.0.2.20 --dst-user cdc_writer --dst-password '<密码>' \
  --tables 'app_db.*' --chunk 20000 --drill

# 定时 + 钉钉简报（HH:MM 或完整 cron）
./bin/cdc-recon ... --daily-at 09:00 \
  --report-dir /var/log/cdc/recon --report-keep 90 \
  --dingtalk-webhook 'https://oapi.dingtalk.com/robot/send?access_token=xxx' \
  --dingtalk-secret 'SECxxxx'
```

支持 `库.表` / `库.*` / `库.前缀*`；通配符只展开「单列整数主键」的表，零匹配直接报错。
四种差异类型：`missing`（整桶只在源端）、`extra`（整桶只在目标端）、`count`（行数不同）、`hash`（行数同内容异）。

## 指标

| 指标 | 含义 |
|---|---|
| `cdc_source_rows_total{op}` | 采集行数（按 c/u/d/ddl） |
| `cdc_source_binlog_pos` | 当前位点 |
| `cdc_source_pending_txns` | 攒批队列里待落库的事务数 |
| `cdc_apply_rows_total{op}` | 落库行数 |
| `cdc_apply_apply_seconds` | 单事务落库耗时 |
| `cdc_apply_merged_groups` | 合并批切出的并发组数 |
| `cdc_apply_progress_dropped_total` | 位点异步队列丢弃数（只影响崩溃后重放范围） |

`cdc_source_pending_txns` 持续增长说明落库跟不上输入，先看目标库写入能力与 `CDC_MAX_OPEN_CONNS`。

## 开发与测试

```bash
make vet          # go vet ./...
make test         # go vet + go test
make race         # go test -race（需要 cgo）
./deploy/ci/ci.sh # 全套：gofmt + vet + build + test + 覆盖率下限 + race
```

覆盖率下限：`source 45% / applier 40% / common 55% / recon 42%`（按实测值下留 5 个百分点）。
开发约定见 [CONTRIBUTING.md](CONTRIBUTING.md)。

## 实测结论

测试环境：Rocky Linux 9.5，MySQL 8.0 双 1 配置（最严格），16 线程。

| 场景 | 结果 |
|---|---|
| 500 TPS 纯写入 20 分钟 | 500.06 TPS，600,566 事务，零失败，位点差 0 |
| 800 TPS + CDC 全链路 | 消费 800.9 事务/秒，积压 0 |
| 三层父子表 + 外键 + 大事务 1 小时 | 800 TPS 零失败，CDC 消化 1235 事务/秒，对账 1449 桶全一致 |
| 大事务 6000 行 | 合并语句后单批 106ms（逐条 995ms） |

历史报告在 [docs/](docs/)，数字口径见各报告开头说明。

## 能力边界

- 只做增量；全量靠外部导入。
- 无主键表不同步；对账不支持复合/字符串主键。
- DCL、VIEW/TRIGGER/PROCEDURE/FUNCTION/EVENT 不传播。
- 从很早的位点重放会重放历史 DDL；外键相关 DDL 可能因顺序失败，重放前建议重建目标库。
- 目标表列比源端少时：严格模式下停机，非严格模式跳过缺列并告警。

## 许可证

[MIT](LICENSE)。安全相关问题请按 [SECURITY.md](SECURITY.md) 私下报告。
