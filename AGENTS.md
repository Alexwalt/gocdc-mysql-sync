# AGENTS.md

给编码代理的常驻上下文：只写稳定事实、路径和验收标准。具体行号易变，用
`rg -n` 现查。不要把本文件或整个源码复述给用户。

## 项目

MySQL binlog → MySQL 的单进程同步工具（Go 1.25）。`cdc-sync` 直连源库与目标库；
读取与落库解耦，中间是本地持久化 spool；`cdc-recon` 独立直连两端对账。

关键语义：

- `read.json`：已读出并 fsync 到 spool 的位点，目标库失联时仍前进。
- `progress.json`：已成功落库的位点，目标库失联时不动。
- `_cdc_applied`：批次幂等占位；`_cdc_progress`：目标端位点；`_cdc_ddl`：DDL 记录。
- spool 中只有已成功落库的文件可以删除。**不要恢复按时间/大小清理未落库文件的
  逻辑**，那等于丢数据；缓存满时应暂停读取并告警。
- 目标库不可用属于可重试失败：消费者队头退避，读取继续；确定性失败
  （`FatalPushError`，4xx 语义）才停机等人工。
- 无主键表不同步；对账只支持单列整数主键；DCL/VIEW/TRIGGER/存储过程不传播。
- 隔离级别必须是 `READ COMMITTED`。

## 常用命令

| 目的 | 命令 |
|---|---|
| 全套检查（唯一真相） | `./deploy/ci/ci.sh`；跳过 race 用 `--fast` |
| 本机无 Go / 统一 Docker | `make test`、`make vet`、`make race`、`make fmt` |
| 构建 | `make build` → `bin/`（产物不入库） |
| 单包/单测 | `go test ./source -run TestName -v` |
| 覆盖率 | `go test -coverprofile=/tmp/cov.out ./applier && go tool cover -func=/tmp/cov.out` |
| 跑格式化 | `gofmt -w <files>`（CI 会拦未格式化文件） |
| 依赖变更 | `make tidy`，不要手改 `go.sum` |
| 回归 | 10K / 2M 按改动分级，见下节；默认不动用 2M |
| 文档检查 | Markdown 围栏成对即可；纯文档改动不必跑回归 |

Go 1.25+。`make` 目标默认在 `golang:1.25-alpine` 容器里执行，首次较慢；本机有 Go
时直接跑 `go` 与 `deploy/ci/ci.sh` 更快但结果应一致。

覆盖率下限（`deploy/ci/ci.sh`）：`source 45% / applier 40% / common 55% / recon 42%`。

## 改动分级与回归门槛

按**风险**选最低够用的验证，不要用低级验证冒充高级验证。拿不准时按高一级处理。

| 级别 | 判定 | 必跑 |
|---|---|---|
| 文档 | 纯 README/指南/CHANGELOG/注释，无代码行为变化 | Markdown 围栏成对；无需回归 |
| 小改动 | 单包内、无行为变化的重构；日志文案；测试自身；配置样例文案 | `gofmt` + `go test ./...`（或相关包） |
| 次要改动 | 单侧行为变化，但不碰位点/幂等/事务边界：SQL 生成与批量合并、列绑定、类型/时区、过滤范围、重试分类、指标/ctl、配置解析 | 小改动项 + **10K 回归** |
| 重大改动 | 读/落解耦、spool、`read.json`/`progress.json`、幂等、事务边界、DDL 顺序、bootstrap、并发落库模型、跨包接口或配置语义、发布构建 | **全套 CI（含 race）+ 10K 冒烟 + 2M 回归** |

命令：

```bash
# 小改动 / 次要改动先跑单元测试
go test ./...                 # 或 go test ./source -run TestName -v
./deploy/ci/ci.sh --fast      # 需要完整静态检查时

# 10K 回归（次要改动验收；约 1 分钟）
cd test/regression
SQL_DIR=$PWD/sql-10k SPORT=13707 DPORT=13709 WORK=/tmp/cdc-reg-10k ./run.sh

# 2M 回归（重大改动验收；默认端口 13407/13409）
cd test/regression
./run.sh
```

- 重大改动先跑 10K 冒烟再跑 2M；**2M 通过才算验收**，失败不要用 10K 结果代替。
- 回归失败需要现场时用 `KEEP=1 ./run.sh`，保留容器与日志再排查；不要先删环境。
- 回归使用 Docker 与固定端口，不要与另一套回归并行；端口占用时用 `SPORT`/`DPORT` 覆盖。
- 纯文档改动不跑回归；但改了 `.go` 就必须至少跑单元测试，不能用「只改一行」跳过。

## 目录职责

| 路径 | 职责 |
|---|---|
| `cmd/cdcsync/` | 同步进程入口：配置装配、起点解析、bootstrap 衔接、信号与排空、ctl 状态 |
| `cmd/cdcrecon/` | 对账 CLI 与定时调度 |
| `cmd/cdcctl/` | 本机控制接口客户端（status/pause/resume/stop/setpos） |
| `source/` | 读取侧：binlog 订阅、事务边界、表结构缓存、spool、消费者、位点、配置、日志、告警、ctl |
| `applier/` | 落库侧：DSN/元数据、SQL 生成与绑定、批量合并、并发分组、DDL、幂等、重试 |
| `bootstrap/` | 一键全量：一致性快照、逻辑导出、批量导入、行数校验 |
| `recon/` | 对账：分桶指纹、差异下钻、通配符展开、简报 |
| `common/` | 共享：规范 JSON、值归一化、分桶 SQL、指标、钉钉 |
| `deploy/` | `.env.example`、compose、Dockerfile、CI 脚本（示例配置可改，真实 `.env` 不入库） |
| `test/regression/` | 回归脚本与 SQL fixture；`FINDINGS.md` 记录已复现/已修复问题 |
| `docs/` | 历史压测报告，仅在性能相关任务时读 |
| `loadgen/`、`cmd/loadgen-multi/` | 内部压测工具，核心逻辑依赖真库，通常不补单测 |

## 不要碰 / 不要整读

- `.git/`、`bin/`、`deploy/data/`、`data/`、`spool/`、`progress.json`、`*.jsonl`：
  运行态或产物。
- `.env`、`certs/`、`*.key`、`*.pem`：凭据与密钥；只改 `.env.example`，且只放占位符。
- `test/regression/sql/`、`test/regression/sql-10k/`：大体积生成数据。不要整文件读；
  用 `rg -n "表名|关键字"` 定位后按 `offset/limit` 读局部。不要为看代码而重跑造数。
- `docs/*.md`：历史报告，除非任务涉及性能数字或容量规划。
- `go.sum`：生成物，通过 `make tidy` 更新。
- 旧仓库地址、已脱敏的主机/域名/业务名/品牌名：不要重新引入。远端只有
  Gitee 新仓库；未经用户明确要求不要 push。

## 先看哪些文件

| 问题/任务 | 入口 |
|---|---|
| 位点不前进、续读起点、事务中间位点 | `source/subscribe.go`、`source/progress.go`、`cmd/cdcsync/main.go`（`resolveStart`） |
| 目标库失联、spool 增长/暂停、排空 | `source/consumer.go`、`source/spool.go`、`source/config.go` |
| 环境变量、默认值、启动校验 | `source/config.go`、`applier/config.go`、`deploy/.env.example` |
| 落库 SQL、类型/时区、缺列 | `applier/apply.go`、`applier/apply_batch.go`、`applier/config.go`、`applier/dsn_test.go` |
| 合并批、并发分组、死锁/顺序 | `applier/batch_exec.go`、`applier/apply_batch.go`、`applier/concurrency.go` |
| 幂等、批次号、progress | `applier/applier.go`、`applier/apply_batch.go`、`applier/local.go` |
| DDL 传播与范围过滤 | `applier/ddl.go`、`source/stmtkind.go`、`applier/ddl_scope_test.go` |
| 全量初始化 | `bootstrap/bootstrap.go`、`bootstrap/dump.go`、`bootstrap/load.go` |
| 对账差异 | `recon/reconciler.go`、`recon/side.go`、`recon/expand.go`、`recon/brief.go` |
| 日志级别/格式 | `source/slog.go`、`source/log_test.go`、`applier/log_test.go` |
| 指标、健康检查、告警 | `common/metrics.go`、`source/alert.go`、`source/ctl.go` |
| 运行时控制 | `source/ctl.go`、`cmd/cdcctl/main.go` |
| 回归失败/数据不一致 | `test/regression/FINDINGS.md`、`test/regression/README.md`、`run.sh` |

## 修改规则

- **SQL 值必须参数绑定**。不得用字符串拼接、`fmt.Sprintf` 或模板把外部输入拼进
  SQL；标识符、时区偏移、DDL 等无法绑定的部分必须来自白名单或受控转换。
- **凭据只从环境变量或密钥服务读取**。源码、测试、示例不得出现可用的凭据字面量；
  示例地址用 RFC 5737（`192.0.2.x`）或 `<密码>` 占位。
- 改逻辑必须补/改单元测试；交付前确认新测试能变红。纯装配代码、压测工具可按
  `CONTRIBUTING.md` 豁免，但抽出的纯函数要测。
- 注释写「为什么」：被否决的方案、踩过的坑、失效条件，不复述代码。
- 涉及落库、位点、幂等、DDL 顺序、类型绑定时，必须回答：重放是否幂等？会不会
  「位点前进但数据没落」或反之？对账能否发现？是否有需人工确认的中断点？
- 行为变化更新 `CHANGELOG.md`；用法/配置变化同步 README、`.env.example` 和部署指南。
- 按「改动分级与回归门槛」选择验证级别；涉及数据正确性时至少 10K，重大改动必须 2M。
- 改 Go 文件用 Edit/Write，不要用 shell heredoc 写 `.go`（本机 hook 会拦截）。
- 提交粒度一提交一件事；提交/推送只在用户明确要求时做。

## 省 token 的工作方式

- 多文件重构、架构选型、行为语义变化：先进入计划模式对齐，再动手。
- 全仓/跨多目录搜索：交给 `Explore` 子代理，只带回结论和 `file:line`，不要把文件
  内容灌进主上下文。
- 已知文件/符号时直接 `rg -n` + `Read offset/limit`；不要先整文件读，也不要打印
  已改文件。用户贴了 `file:line` 或报错尾部 20 行时，从该处开始。
- 最终回复只给：改了什么文件、验证命令与结果、剩余风险；不重复代码、不复述方案。
- 验收标准尽量一次说清（例如「`go test ./source` 通过且不改公开 API」），避免来回。