# 变更记录

按版本倒序。只记**行为变化**，不记重构与格式调整。

## 1.1.0

### 新增：一键全量初始化（bootstrap）

- `CDC_BOOTSTRAP=1` 时，进程启动先做一致性快照：`FLUSH TABLES WITH READ LOCK` →
  `SHOW MASTER STATUS` → `START TRANSACTION WITH CONSISTENT SNAPSHOT` → 解锁，与
  `mysqldump --single-transaction --master-data=2` 的位点对齐方式一致。
- 逻辑导出订阅范围内的基表（排除生成列），按 1000 行/4MB 分批参数化 `INSERT`
  导入目标库，导入后逐表比对行数。
- 快照位点写入 `progress.json` 后立即开始增量，不需要再填 `CDC_START_FILE/POS`。
- 目标已有同名表默认拒绝；`CDC_BOOTSTRAP_FORCE=1` 才 `DROP` 重建。
- 边界：源库账号需要 `RELOAD`；无主键表跳过；视图/触发器/存储过程不导出；
  中断不续传，重跑需 `FORCE=1`。

### 版本

- `cdc-sync` / `cdc-recon` 版本号升至 `1.1.0`。

## 1.0.0

首个开源版本。把原先「采集端 + 接收端 + 中间 HTTPS 服务」的两进程架构合并为
**单进程直连**，对账改为两端直连，并移除报文加密、签名与 nginx 依赖。

### 架构

- `cdc-sync`：读源库 binlog，按事务攒批，直接写目标库。幂等靠 `_cdc_applied`，
  位点写 `_cdc_progress`，DDL 记录写 `_cdc_ddl`。
- `cdc-recon`：源库与目标库都直连，分桶指纹对账，支持单次与定时（cron）+ 钉钉简报。
- `cdcctl`：连本机回环控制接口，查看状态、暂停/恢复、停止、改位点。

### 保留并强化的行为

- 事务边界整批落库；批内按行冲突分组并行，含不可判定事务时退化为严格串行。
- DDL 自动传播，按订阅库/表范围过滤；DCL 不传播。
- 大事务按行数/字节识别，单独成批。
- 本地事务缓存覆盖单事务、大事务与 DDL 三条路径（此前只有合并批写缓存）。
- 持续失败告警统一到一套阈值（`CDC_ALERT_*`），恢复后发通知。
- 位点只前进；`cdcctl setpos` 需二次确认。

### 修复

- **DDL 失败后重放被幂等表跳过**：DDL 执行失败时撤销该批的 `_cdc_applied` 占位，
  否则重放命中 duplicate 会跳过整批（含未执行的 DDL），两端结构永久不一致且不报错。
- `CDC_SKIP_PROGRESS` 此前从未被解析；现在真正生效（仍仅用于压测）。
- `duplicate` 计数此前从不递增；现在幂等命中会计数。

### 配置

- 统一为 `SRC_*` / `DST_*` / `CDC_*`，删除 `SINK_*` 与 `CDC_PUSH_*` / `CDC_CRYPT_KEY` /
  `CDC_HMAC_KEY` 等传输配置。
- `CDC_SERVER_ID` 默认值改为 `1001`，`CDC_TASK_ID` 默认 `app`。
- 同一份 `CDC_SCHEMAS` 同时用于源端过滤与目标端把关。

### 已知边界

- 只做增量；全量必须外部导入。
- 无主键表不同步；对账仅支持单列整数主键。
- 从很早的位点重放会重放历史 DDL；外键相关 DDL 可能因顺序失败，重放前建议重建目标库。
- 对账的接口模式已移除；两端不在同一网络时，需要让对账进程所在机器能同时访问两端。