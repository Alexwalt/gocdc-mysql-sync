-- =============================================================================
--  迁移结果核对：在【源库】和【目标库】各执行一次，逐表对比 行数 与 校验和
-- =============================================================================
--  原理：校验和 = 每行各列拼成字符串后算 CRC32，再对全表按位异或
--        与行的物理顺序无关，只取决于内容；两边内容完全一致，结果就完全一致
--  用法：
--    1. 目标库是 MySQL 时，把下面的 USE 改成目标库名（默认 cdc_regression）
--    2. 两边各跑一次，输出存成文件后对比
--         mysql --default-character-set=utf8mb4 -h<地址> -u<账号> -p < 03-verify.sql > verify.txt
--    3. 逐表对比 `行数` 和 `校验和`；对不上的表，用最后的抽样明细缩小范围
--  注意：
--    - 脚本已把会话时区固定为 +08:00。两边时区不同的话，TIMESTAMP 列会算出不同的校验和
--    - 目标库不是 MySQL（PG / Doris / ClickHouse 等）时，数字和时间的文本格式不同，
--      校验和不能直接对比，只能对比行数，或把第 3 节的 SQL 改写成目标库语法
--    - 1000 万行全表扫描，每张大表约十几秒到几十秒
--    - cdc-sync 自带"数据校验"任务，本脚本是独立于它的第二道核对
--    - 输出里故意不带时间戳：两边各存成一个文件后直接 diff，没有差异就是完全一致
--      （quick-start.sh 的"核对一致性"就是这么比的）
-- =============================================================================
SET NAMES utf8mb4;
SET SESSION time_zone = '+08:00';
USE cdc_regression;

SELECT DATABASE() AS `库`, @@version AS `版本`, @@session.time_zone AS `会话时区`;

-- ---------------------------------------------------------------------------
-- 1. 行数（便宜，先比这个）
-- ---------------------------------------------------------------------------
SELECT 't_user' AS `表名`, COUNT(*) AS `行数` FROM t_user
UNION ALL SELECT 't_goods', COUNT(*) FROM t_goods
UNION ALL SELECT 't_order', COUNT(*) FROM t_order
UNION ALL SELECT 't_appraisal', COUNT(*) FROM t_appraisal
UNION ALL SELECT 't_type_coverage', COUNT(*) FROM t_type_coverage
UNION ALL SELECT 't_user_favorite', COUNT(*) FROM t_user_favorite
UNION ALL SELECT 't_app_feedback', COUNT(*) FROM t_app_feedback;

-- ---------------------------------------------------------------------------
-- 2. 行数 + 校验和（内容不一致时，校验和几乎必然不同；CRC32 只有 32 位，撞上的概率约 43 亿分之一）
--    可空列用 IFNULL 包住：CONCAT_WS 会跳过 NULL，不包的话"a,空,b"和"a,b,NULL"会算成一样
--    局限：校验和是全表按位异或，成对出现的完全相同行会互相抵消，所以无主键表另算了一个"重复行数"
-- ---------------------------------------------------------------------------
SELECT 't_user' AS `表名`, COUNT(*) AS `行数`,
       BIT_XOR(CAST(CRC32(CONCAT_WS('#',
              id, user_no, nickname, IFNULL(real_name, '~N~'),
              phone, gender, IFNULL(province, '~N~'), IFNULL(city, '~N~'),
              level, status, total_amount, IFNULL(tags, '~N~'),
              IFNULL(last_login_at, '~N~'), IFNULL(remark, '~N~'), is_deleted, created_at,
              updated_at)) AS UNSIGNED)) AS `校验和`
FROM t_user;

SELECT 't_goods' AS `表名`, COUNT(*) AS `行数`,
       BIT_XOR(CAST(CRC32(CONCAT_WS('#',
              id, goods_no, goods_name, brand_id,
              category_id, price, original_price, condition_level,
              status, cover_img, IFNULL(images, '~N~'), IFNULL(description, '~N~'),
              source, seller_user_id, IFNULL(weight_gram, '~N~'), is_deleted,
              created_at, updated_at)) AS UNSIGNED)) AS `校验和`
FROM t_goods;

SELECT 't_order' AS `表名`, COUNT(*) AS `行数`,
       BIT_XOR(CAST(CRC32(CONCAT_WS('#',
              id, order_no, user_id, goods_id,
              order_status, pay_status, IFNULL(pay_type, '~N~'), goods_price,
              discount_amount, pay_amount, receiver_name, receiver_phone,
              receiver_province, receiver_city, receiver_address, IFNULL(buyer_remark, '~N~'),
              IFNULL(pay_time, '~N~'), IFNULL(ship_time, '~N~'), IFNULL(finish_time, '~N~'), IFNULL(cancel_reason, '~N~'),
              is_deleted, created_at, updated_at)) AS UNSIGNED)) AS `校验和`
FROM t_order;

SELECT 't_appraisal' AS `表名`, COUNT(*) AS `行数`,
       BIT_XOR(CAST(CRC32(CONCAT_WS('#',
              id, appraisal_no, order_id, goods_id,
              user_id, appraisal_status, IFNULL(appraisal_result, '~N~'), IFNULL(appraiser_id, '~N~'),
              appraisal_fee, IFNULL(report_no, '~N~'), IFNULL(barcode, '~N~'), IFNULL(images, '~N~'),
              IFNULL(conclusion, '~N~'), IFNULL(finished_at, '~N~'), created_at, updated_at)) AS UNSIGNED)) AS `校验和`
FROM t_appraisal;

SELECT 't_type_coverage' AS `表名`, COUNT(*) AS `行数`,
       BIT_XOR(CAST(CRC32(CONCAT_WS('#',
              id, case_name, IFNULL(c_tinyint, '~N~'), IFNULL(c_tinyint_u, '~N~'), IFNULL(c_smallint, '~N~'),
              IFNULL(c_smallint_u, '~N~'), IFNULL(c_mediumint, '~N~'), IFNULL(c_mediumint_u, '~N~'), IFNULL(c_int, '~N~'), IFNULL(c_int_u, '~N~'),
              IFNULL(c_bigint, '~N~'), IFNULL(c_bigint_u, '~N~'), IFNULL(c_float, '~N~'), IFNULL(c_double, '~N~'), IFNULL(c_decimal, '~N~'),
              IFNULL(c_money, '~N~'), IFNULL(c_bit1, '~N~'), IFNULL(c_bit8, '~N~'), IFNULL(c_char, '~N~'), IFNULL(c_varchar, '~N~'),
              IFNULL(c_tinytext, '~N~'), IFNULL(c_text, '~N~'), IFNULL(c_mediumtext, '~N~'), IFNULL(c_binary, '~N~'), IFNULL(c_varbinary, '~N~'),
              IFNULL(c_blob, '~N~'), IFNULL(c_date, '~N~'), IFNULL(c_time, '~N~'), IFNULL(c_year, '~N~'), IFNULL(c_datetime, '~N~'),
              IFNULL(c_datetime3, '~N~'), IFNULL(c_datetime6, '~N~'), IFNULL(c_timestamp, '~N~'), IFNULL(c_timestamp3, '~N~'), IFNULL(c_enum, '~N~'),
              IFNULL(c_set, '~N~'), IFNULL(c_json, '~N~'))) AS UNSIGNED)) AS `校验和`
FROM t_type_coverage;

SELECT 't_user_favorite' AS `表名`, COUNT(*) AS `行数`,
       BIT_XOR(CAST(CRC32(CONCAT_WS('#',
              user_id, goods_id, fav_type, IFNULL(remark, '~N~'),
              created_at, updated_at)) AS UNSIGNED)) AS `校验和`
FROM t_user_favorite;

SELECT 't_app_feedback' AS `表名`, COUNT(*) AS `行数`,
       BIT_XOR(CAST(CRC32(CONCAT_WS('#',
              user_id, content, client_ver, created_at)) AS UNSIGNED)) AS `校验和`
FROM t_app_feedback;

-- ---------------------------------------------------------------------------
-- 3. 抽样明细：各表头尾各取几行，两边肉眼对比
--    想竖排显示，把语句结尾的分号换成 \G
--    （quick-start.sh 只比较这一行之前的内容：行数 + 校验和）
-- ---------------------------------------------------------------------------
SELECT '以下是抽样明细' AS `分界`;
SELECT * FROM t_user        ORDER BY id DESC LIMIT 3;
SELECT * FROM t_goods       ORDER BY id DESC LIMIT 3;
SELECT * FROM t_order       ORDER BY id DESC LIMIT 3;
SELECT * FROM t_appraisal   ORDER BY id DESC LIMIT 3;

-- 无主键表：源库有 200 行完全重复（跑过 02 脚本前），目标库若做了去重，这里会小于 200
SELECT COUNT(*) - COUNT(DISTINCT user_id, content, client_ver, created_at) AS `重复行数` FROM t_app_feedback;
