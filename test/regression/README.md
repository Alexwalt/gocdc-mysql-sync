# 迁移回归测试（MySQL → MySQL，200 万行）

一套可重复执行的回归：两个 MySQL 8.0 实例、7 张表、200 万基础数据，覆盖类型边界、
唯一键、JSON、复合主键、无主键表，以及增量 DML、目标库手改、DDL 与对账。

数据与场景来自一份第三方迁移工具的测试包，已按 `cdc-sync` 的架构改写：库名、
地址、品牌与个人路径均已剔除；规模从 1000 万降到 200 万。

## 规模

| 表 | 行数 | 覆盖点 |
|---|---|---|
| `t_user` | 20 万 | 两个唯一键、JSON、可空时间 |
| `t_goods` | 40 万 | TEXT + JSON 大字段、联合索引 |
| `t_order` | 80 万 | 最大表；主键故意不连续 |
| `t_appraisal` | 60 万 | 可空唯一键、VARCHAR(1000) |
| `t_type_coverage` | 62 | 35 列覆盖整数/浮点/BIT/二进制/Emoji/零宽字符/日期边界/深层 JSON |
| `t_user_favorite` | 1 万 | 复合主键、utf8 字符集 |
| `t_app_feedback` | 1 万 | **无主键**，含 200 行完全重复 |

增量脚本再写入 20 万用户、20 万商品、2 万条更新，分 10 个小事务。

## 前置

- Docker（能拉 `mysql:8.0`），约 4 GB 空闲磁盘。
- 端口 `13407`（源库）、`13409`（目标库）可用。
- 不需要本机装 MySQL 客户端或 Go：脚本用容器内客户端，并在容器里编译 `cdc-sync`。

## 一键执行

```bash
cd test/regression
./run.sh
```

脚本会：起两个容器 → 源库造 200 万行 → 全量 dump 到目标库 → 从 dump 位点启动
`cdc-sync` → 校验基线 → 暂停同步、在目标库埋入增/改/删 → 恢复 → 源库增量写入
→ 追平 → 对账 → 打印结论 → 清理。

保留环境排查：`KEEP=1 ./run.sh`。之后可手动看容器 `cdc-reg-src` / `cdc-reg-dst`
和 `/tmp/cdc-regression/` 下的日志与报告。

## 分步执行

```bash
./run.sh up       # 起容器、建账号、造数、dump 到目标库
./run.sh sync     # 从 dump 位点启动 cdc-sync
./run.sh verify   # 两边跑 03-verify.sql，diff 行数与校验和
./run.sh scenario # 04 目标库埋点 → 恢复 → 05 增量 → 04b → 02
./run.sh recon    # cdc-recon 对 4 张单列整数主键表
./run.sh down     # 删容器与临时目录
```

SQL 在 `sql/`，可按需单独执行；每个文件开头的注释写了用途与防重复自检。

## 预期结果（按 cdc-sync 的真实语义）

`t_app_feedback` 无主键，不同步；脚本启动时用 `CDC_TABLES` 把它排除，否则任一
UPDATE 都会让同步以 409 停下。`t_user_favorite` 是复合主键，可以落库但不能对账。

| 检查 | 预期 |
|---|---|
| 基线（仅全量 dump） | 7 张表行数与校验和完全一致 |
| 增量后 `t_goods` / `t_order` / `t_appraisal` | 完全一致 |
| 增量后 `t_user` | 目标库比源库少 1 行（id=200 被目标库删掉，源端 UPDATE 不会补回） |
| id=100 的昵称 | 被源库整行覆盖（本工具按整行镜像 UPDATE，不做列级合并） |
| 目标库独有的 1200001/1200002 | 被源库 02 脚本的同主键 INSERT 覆盖 |
| `t_user_favorite` | 复合主键可以同步，但 `cdc-recon` 不支持，跳过 |
| `cdc-recon` | `t_goods`/`t_order`/`t_appraisal` 退出码 0；`t_user` 退出码 1（差 1 行） |

首轮 2M 实测发现的两处校验和不一致均已修复并在同一套数据上复验：
`t_type_coverage`（目标会话时区）与 `t_user_favorite`（复合主键合并）。
详见 [FINDINGS.md](FINDINGS.md)。

这些差异是设计取舍，不是缺陷：无主键表无法幂等定位，目标库手动删除的行不会被
UPDATE「复活」，整行镜像必然覆盖未变更列。要列级合并与「补回删除行」，需要行级
before-image 合并策略，不在当前能力范围内。

## 清理

```bash
./run.sh down
```

容器与 `/tmp/cdc-regression` 会被删除；binlog 随容器一起消失。

## Web 浮点全量快照

为临时隔离的 MySQL 8.0.30 或更新的 8.0 实例开启 Binlog，通过环境变量
`CDC_TEST_SNAPSHOT_MYSQL_DSN` 提供可建库、取 Binlog 位点及获取全局读锁的测试连接。
测试会创建并清理两个随机命名的 schema。

```bash
go test -count=1 -v ./cmd/cdcweb -run '^Test(MySQLPreciseSnapshotRoundTrip|FloatSnapshotLiteral)$'
```

回归覆盖三条已发现丢精度的 FLOAT 数据、混合列类型、不可见主键和生成列，
并在快照开启后写入两张源表，断言两张目标表仍得到同一 Binlog 位点的快照。
