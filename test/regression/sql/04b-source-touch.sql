-- =============================================================================
--  场景 1 · 第 3 步：在【源库】上动那几行 —— 在【源库】执行
-- =============================================================================
--  作用：04 在目标库改了 id=100、删了 id=200。这里让源库对这两行各做一次 UPDATE，
--        产生增量，看同步过去之后目标库的这两行变成什么样
--  用法：04 之后，任务处于【运行】状态时在【源库】执行（05 前后都行）
--          mysql --default-character-set=utf8mb4 -h<源库地址> -u<账号> -p < 04b-source-touch.sql
--        等同步追平，到【目标库】跑 07-see-target.sql
--  注意（两个实例的 hostname / server_uuid 相同，脚本认不出连的是哪台，只能靠 -h 地址区分）：
--    1. id=100 故意只改 level 和备注，不碰昵称。到目标库一看昵称就知道同步是
--       "只更新变化的列" 还是 "整行覆盖"
--    2. 目标库已经没有 id=200。源库对它做 UPDATE，同步到目标库时找不到这一行，
--       工具可能补插回来、可能忽略、也可能报错暂停任务 —— 这是最值得看的地方
--    3. 只跑一次
-- =============================================================================
SET NAMES utf8mb4;
SET SESSION time_zone = '+08:00';
USE cdc_regression;

-- 防重复：id=200 的备注已带标记说明跑过了
SET @done := (SELECT COUNT(*) FROM t_user WHERE id = 200 AND remark LIKE '%[04b]%');
SET @sql := IF(@done = 0, 'SELECT ''自检通过'' AS `结果`', 'SELECT * FROM 本脚本已经跑过了_要重来请先重跑01脚本');
PREPARE chk FROM @sql;
EXECUTE chk;
DEALLOCATE PREPARE chk;

UPDATE t_user SET level = IF(level >= 6, 5, level + 1), remark = CONCAT(IFNULL(remark, ''), ' [04b]'), updated_at = NOW()
WHERE id = 100;
SELECT '1. 源库修改 id=100（只动 level 和备注，不动昵称）' AS `步骤`, ROW_COUNT() AS `影响行数（应为 1）`;

UPDATE t_user SET level = IF(level >= 6, 5, level + 1), remark = CONCAT(IFNULL(remark, ''), ' [04b]'), updated_at = NOW()
WHERE id = 200;
SELECT '2. 源库修改 id=200（目标库已经没有这一行）' AS `步骤`, ROW_COUNT() AS `影响行数（应为 1）`;

SELECT id, level, nickname, remark FROM t_user WHERE id IN (100, 200);
SELECT CONCAT('结束。等同步追平后，到【目标库】跑 07-see-target.sql') AS `下一步`;
