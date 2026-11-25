# 回归发现（2026-11，2M 规模首轮）

一次完整执行：2,000,000 行基础数据（0.92 GB）、732 MB dump、增量 400,000 行、binlog 增长约 146 MB。

## 通过项

- 基线（全量 dump 后）：7 张表行数与 CRC32 校验和完全一致。
- 增量后 `t_goods` / `t_order` / `t_appraisal`：行数与校验和一致；`cdc-recon` 退出码 0
  （604,899 / 807,199 / 605,000 行，分桶全一致）。
- `t_user`：目标端恰好少 1 行（id=200）。这是预期行为：目标库先删了该行，源端随后
  UPDATE 找不到行，不补插、不报错。
- 暂停/恢复、追平、对账耗时正常；`_cdc_progress` 位点与源库 `SHOW MASTER STATUS` 精确一致。

## 待查差异（非预期）

| 表 | 源库 | 目标库 | 校验和 |
|---|---|---|---|
| `t_type_coverage` | 59 行 | 59 行 | 不一致 |
| `t_user_favorite` | 18,000 行 | 18,000 行 | 不一致 |

行数相同而校验和不同，说明有列值被改写。两张表都在 02 脚本里被 UPDATE：

- `t_type_coverage`：`c_varchar` 追加文本、`c_timestamp3 = NOW(3)`。35 列类型覆盖表，
  最可疑的是 TIMESTAMP 渲染/时区：go-mysql 的 `TimestampStringLocation` 为 UTC，
  而源库会话时区是 +08:00；若 UPDATE 事件里的 TIMESTAMP 按 UTC 墙钟写成字符串，
  目标端会差 8 小时。
- `t_user_favorite`：`fav_type` / `remark` 更新。该表有 TIMESTAMP 自动更新列，
  同样怀疑时间列；字符集为 utf8（3 字节），也不能排除字符集转换。

两处都指向 **TIMESTAMP 列的时区/渲染**，而不是行定位或幂等。下一步：保留环境
（`KEEP=1 ./run.sh`）后按 `id` 逐行 diff 这两张表，定位到具体列；若是 TIMESTAMP
时区问题，需要把 binlog 时间按 `CDC_TZ_OFFSET` 归一化，并补一条端到端测试。

在此之前，请勿把 `t_type_coverage` 与 `t_user_favorite` 的校验和一致当作验收条件。
`t_app_feedback` 无主键，不在同步范围（脚本用 `CDC_TABLES` 排除），它的差异是预期内。