-- =============================================================================
--  场景 1 看结果：目标库现在是什么样 —— 在【目标库】执行，只读，随时可以跑
-- =============================================================================
--  每个查询上方写了"怎么读"。两个实例的 hostname / server_uuid 相同，脚本认不出
--  连的是哪台，执行时请核对 -h 是目标库的地址
-- =============================================================================
SET NAMES utf8mb4;
SET SESSION time_zone = '+08:00';
USE cdc_regression;

-- 0. 行数
--    01 跑完是 100 万 / 200 万；05 追平后是 200 万 / 300 万；再跑过 02 是 202 万 / 300.5 万
--    行数还在涨 = 还在追
SELECT 't_user' AS `表名`, COUNT(*) AS `行数` FROM t_user
UNION ALL SELECT 't_goods', COUNT(*) FROM t_goods;

-- 1. 04 在目标库插的那两行
--    user_no 是 TGT-U-… = 目标库独有的数据保住了；一行都没有 = 被同步冲掉了
--    跑过 02 以后：昵称变成"…新"、user_no 变成 N00… = 源库同主键的行覆盖了目标库；
--                 还是 TGT-U-… = 主键冲突时跳过了源库的行
SELECT id, user_no, nickname, remark, created_at FROM t_user WHERE id IN (1200001, 1200002) ORDER BY id;

-- 2. 04 改过的那一行（源库原昵称是"姓+名"，04b 只把 level 加了 1）
--    昵称还是"【目标库改过】"= 目标库的手动修改没被覆盖，同步只更新了变化的列
--    昵称变回姓名 = 被源库整行覆盖
--    没跑 04b 时昵称一定是"【目标库改过】"，这不说明任何问题：源库没动它，就没有增量
SELECT id, level, nickname, remark, updated_at FROM t_user WHERE id = 100;

-- 3. 04 删掉的那一行
--    跑过 04b 后是 1 = 源库一有更新，工具把目标库缺的这行补了回来
--    还是 0 = 没补，两边从此差一行，核对会对不上
--    任务因为这一行报错或暂停，也是一种结果：记下报错内容
SELECT COUNT(*) AS `id=200 在目标库的行数` FROM t_user WHERE id = 200;

-- 4. t_user 的行数和校验和：两边各跑一次本脚本，这一行相同 = t_user 完全一致
--    （列的拼法和 03 里 t_user 那条不同，只和本脚本自己的结果比；全库核对请用 03）
SELECT 't_user' AS `表名`, COUNT(*) AS `行数`,
       BIT_XOR(CAST(CRC32(CONCAT_WS('#', id, user_no, nickname, real_name, phone, level, remark, updated_at)) AS UNSIGNED)) AS `校验和`
FROM t_user;
