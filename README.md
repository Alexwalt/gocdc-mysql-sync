# gocdc-mysql-sync

把 MySQL 的 binlog 变更实时同步到另一个 MySQL 实例的 Go 程序。**一个进程直连源库与目标库**，
外加一个独立的对账工具。不依赖消息队列、不经过中间服务，也不需要双方网络能互通以外的额外中间件。

## 数据流

```mermaid
flowchart LR
    SRC[("源库 MySQL<br/>binlog ROW")]
    DST[("目标库 MySQL")]
    META[("cdc_meta<br/>_cdc_applied / _cdc_progress / _cdc_ddl")]

    subgraph SYNC["cdc-sync（单进程）"]
        R["读取协程<br/>BinlogSyncer"]
        SP[("本地缓存 spool<br/>每事务 fsync")]
        C["落库消费者<br/>按位点顺序"]
        R -->|"spool.Write + read.json"| SP
        SP -->|"按 (file, pos) 消费"| C
    end

    SRC -->|binlog| R
    C -->|"ApplyBatch / ApplyMerged"| DST
    C --- META

    RECON["cdc-recon"]
    SRC -.->|直连比对| RECON
    DST -.->|直连比对| RECON
```

读与落是解耦的：目标库失联时读取继续、只落盘不落库，位点语义分开记录。

```mermaid
sequenceDiagram
    autonumber
    participant S as 源库
    participant R as 读取协程
    participant P as spool
    participant C as 落库消费者
    participant T as 目标库
    S->>R: binlog 事务提交
    R->>P: Write + fsync
    R->>R: read.json 前进
    R->>C: 通知
    C->>P: 按 (file, pos) 读取
    C->>T: 落库（_cdc_applied 幂等）
    T-->>C: OK
    C->>P: 删除已落库文件
    C->>C: progress.json 前进
    Note over C,T: 目标库不可用时停在队头退避；读取与落盘继续，缓存增长
```

## 特性

- **一键全量初始化**：`CDC_BOOTSTRAP=1` 时进程自己取一致性快照、逻辑导出/导入目标库，
  位点落盘后直接开始增量；目标已有表默认拒绝，`CDC_BOOTSTRAP_FORCE=1` 才清空重建。
- **事务边界同步**：按 binlog 事务整批落库，批内原子提交；崩溃重放靠 `_cdc_applied` 幂等。
- **DDL 传播**：源库 `CREATE` / `ALTER` / `DROP` / `RENAME` / `TRUNCATE` 随位点顺序同步到目标库；
  DCL（`GRANT` / `CREATE USER`）不传播。范围外 DDL 不转发。
- **并发落库**：批内事务按行冲突分组，组间并行、组内串行；有不可判定事务时整批退化为严格串行，
  防止「后提交的旧镜像覆盖新值」。
- **大事务**：按行数/字节识别，单独成批；不会被攒批队列拖住。
- **读/落解耦**：读取侧持续读 binlog 并写本地缓存（`read.json` 前进），落库由独立
  消费者按位点顺序追（`progress.json` 前进）。目标库失联期间读取不中断、不丢数据；
  缓存达到上限才暂停读取并告警。恢复后自动追平，不依赖源库旧 binlog。
- **对账**：按主键等宽分桶算 XOR/SUM 指纹，差异桶下钻到具体行；支持定时对账与钉钉简报。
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

首次部署、目标库为空时，可让进程自己完成全量初始化：在 `.env` 设
`CDC_BOOTSTRAP=1`（目标已有同名表再加 `CDC_BOOTSTRAP_FORCE=1`）后 `up`，
日志出现「初始化完成，增量起点」即进入增量；之后去掉 `CDC_BOOTSTRAP` 重启即可续读。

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
- **全量 + 增量**：可用内置初始化（`CDC_BOOTSTRAP=1`，源库需 `RELOAD` 权限）一键完成，
  也可继续用 `mysqldump` 外部导入；增量从快照位点自动接上。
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
| `CDC_TASK_ID` | `app` | 任务号，多个同步进程共用一个目标库时必须不同 |
| `CDC_ISOLATION` | `READ COMMITTED` | 必须是 RC；启动时向目标库核实 |
| `CDC_BOOTSTRAP` | `0` | 置 1 先全量初始化再增量；源库需 `RELOAD` |
| `CDC_SPOOL_DIR` | `<CDC_OUT_DIR>/spool` | 本地事务缓存目录，生产建议挂卷 |
| `CDC_MAX_OPEN_CONNS` | `32` | 目标库连接池，同时是落库并发度上限 |
| `CDC_CTL_TOKEN` | 空 | 为空则控制接口不启动 |
| `CDC_DRY_RUN` | `0` | 只走流程不落库，正式接数据前必须关掉 |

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
| `cdc_source_binlog_pos` | 读取位点（已读出并落盘） |
| `cdc_source_spool_txns` / `_bytes` | 本地缓存里待落库的事务数与占用 |
| `cdc_source_spool_paused` | 缓存达到上限、读取暂停 |
| `cdc_source_pending_txns` | 同 `spool_txns`（兼容旧面板） |
| `cdc_apply_rows_total{op}` | 落库行数 |
| `cdc_apply_apply_seconds` | 单事务落库耗时 |
| `cdc_apply_merged_groups` | 合并批切出的并发组数 |
| `cdc_apply_progress_dropped_total` | 位点异步队列丢弃数（只影响崩溃后重放范围） |

`progress.json` 是已落库位点，`read.json` 是已读并落盘位点。目标库不可用时
`read.json` 继续前进、`progress.json` 不动、`cdc_source_spool_txns` 增长；
恢复后消费者自动追平。缓存持续增长说明落库落后，先看目标库写入能力与
`CDC_MAX_OPEN_CONNS`；`cdc_source_spool_paused=1` 表示缓存到顶、读取已暂停。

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

- 增量同步；全量可走内置 bootstrap（只导出订阅范围内的基表）或外部 dump。
- 无主键表不同步；对账不支持复合/字符串主键。
- DCL、VIEW/TRIGGER/PROCEDURE/FUNCTION/EVENT 不传播。
- 从很早的位点重放会重放历史 DDL；外键相关 DDL 可能因顺序失败，重放前建议重建目标库。
- 目标表列比源端少时：严格模式下停机，非严格模式跳过缺列并告警。

## 许可证

[MIT](LICENSE)。安全相关问题请按 [SECURITY.md](SECURITY.md) 私下报告。