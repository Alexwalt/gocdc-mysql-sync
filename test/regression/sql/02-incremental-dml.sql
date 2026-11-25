-- =============================================================================
--  cdc-sync 增量同步验证：在【源库】上制造各类变更，看目标库能否跟得上
-- =============================================================================
--  前提：01 脚本已跑完，cdc-sync 任务已启动（全量进行中、或已进入增量，都可以跑）
--  用法：在源库执行，只跑一次
--          mysql --default-character-set=utf8mb4 -h<源库地址> -u<账号> -p < 02-incremental-dml.sql
--        每一步后面都跟一行"影响行数"；跑完等增量追平，再在两边各跑 03-verify.sql 对比
--  注意：
--    1. 只能跑一次：开头有自检，跑过会直接报错停下 —— 想重来请先重跑 01 脚本
--    2. 第 5 节 DDL 默认注释掉：任务没开 DDL 同步就不要执行
--    3. 建议放在最后跑（04 → 05 → 04b → 本脚本）。它新增的用户用的是自增主键，
--       如果目标库里已经有同主键的行（04 脚本在目标库插的那两行），这里正好能观察到
--       cdc-sync 遇到主键冲突时怎么处理
--    4. 无主键表 t_app_feedback 的 UPDATE / DELETE：没有主键，同步工具通常定位不到行，
--       目标库和源库对不上属于预期内，不是脚本问题
-- =============================================================================
SET NAMES utf8mb4;
SET SESSION time_zone = '+08:00';
SET SESSION autocommit = 1;
USE cdc_regression;

-- 防重复：3.7 新增的那一行还在，说明本脚本跑过了
-- （本脚本不幂等：重复执行会把前面的 UPDATE / DELETE 再做一遍，然后停在唯一键冲突上）
SET @done := (SELECT COUNT(*) FROM t_type_coverage WHERE case_name = '增量测试新增');
SET @sql := IF(@done = 0, 'SELECT ''自检通过'' AS `结果`', 'SELECT * FROM 本脚本已经跑过了_要重来请先重跑01脚本');
PREPARE chk FROM @sql;
EXECUTE chk;
DEALLOCATE PREPARE chk;

SELECT '开始' AS `步骤`, NOW(0) AS `时间`;

-- ---------------------------------------------------------------------------
-- 1. UPDATE：普通行、NULL 与非 NULL 互换、大字段、特殊表
-- ---------------------------------------------------------------------------
UPDATE t_order SET order_status = 3, updated_at = NOW(3)
WHERE id BETWEEN 1 AND 500000 AND order_status = 2;
SELECT '1.1 t_order 待发货→待收货' AS `步骤`, ROW_COUNT() AS `影响行数`;

UPDATE t_user SET real_name = NULL WHERE id <= 20000 AND real_name IS NOT NULL;
SELECT '1.2 t_user real_name 有值→NULL' AS `步骤`, ROW_COUNT() AS `影响行数`;

UPDATE t_user SET real_name = '补录姓名', updated_at = NOW() WHERE id > 20000 AND id <= 30000 AND real_name IS NULL;
SELECT '1.3 t_user real_name NULL→有值' AS `步骤`, ROW_COUNT() AS `影响行数`;

UPDATE t_goods SET description = REPEAT('更新后的商品描述。', 500), updated_at = NOW(3) WHERE id BETWEEN 1 AND 200;
SELECT '1.4 t_goods 8KB 长文本' AS `步骤`, ROW_COUNT() AS `影响行数`;

UPDATE t_appraisal SET images = JSON_ARRAY('https://img.example.com/appraisal/updated_1.jpg', 'https://img.example.com/appraisal/updated_2.jpg')
WHERE id BETWEEN 1 AND 200;
SELECT '1.5 t_appraisal JSON 改写' AS `步骤`, ROW_COUNT() AS `影响行数`;

UPDATE t_type_coverage
SET c_varchar = CONCAT(c_varchar, ' [已更新]'), c_timestamp3 = NOW(3)
WHERE c_varchar IS NOT NULL AND CHAR_LENGTH(c_varchar) <= 240;     -- 跳过取满 255 字的那行，否则严格模式报超长
SELECT '1.6 t_type_coverage 各类型行' AS `步骤`, ROW_COUNT() AS `影响行数`;

UPDATE t_user_favorite SET fav_type = 3, remark = '改过' WHERE user_id <= 500;
SELECT '1.7 t_user_favorite 联合主键行' AS `步骤`, ROW_COUNT() AS `影响行数`;

UPDATE t_app_feedback SET content = CONCAT(content, '（已处理）') WHERE user_id BETWEEN 1 AND 3000;
SELECT '1.8 t_app_feedback 无主键行（含重复行）' AS `步骤`, ROW_COUNT() AS `影响行数`;

-- ---------------------------------------------------------------------------
-- 2. DELETE：制造新的主键空洞、删特殊表的行
-- ---------------------------------------------------------------------------
DELETE FROM t_order WHERE id BETWEEN 400000 AND 401000;
SELECT '2.1 t_order 删除一段' AS `步骤`, ROW_COUNT() AS `影响行数`;

DELETE FROM t_type_coverage WHERE case_name LIKE '整数%';
SELECT '2.2 t_type_coverage 删除整数用例' AS `步骤`, ROW_COUNT() AS `影响行数`;

DELETE FROM t_app_feedback WHERE user_id BETWEEN 1 AND 200;
SELECT '2.3 t_app_feedback 删除（含重复行）' AS `步骤`, ROW_COUNT() AS `影响行数`;

DELETE FROM t_user_favorite WHERE goods_id BETWEEN 1000 AND 1999 AND fav_type = 3;
SELECT '2.4 t_user_favorite 删除' AS `步骤`, ROW_COUNT() AS `影响行数`;

-- ---------------------------------------------------------------------------
-- 3. INSERT：自增主键接着往上长；无主键表插入
-- ---------------------------------------------------------------------------
INSERT INTO t_user (user_no, nickname, real_name, phone, gender, province, city, level, status, total_amount,
                    tags, last_login_at, remark, is_deleted, created_at, updated_at)
-- 手机号带 +86 前缀：01 脚本生成的都是 1 开头的 11 位号码，两边不会撞 uk_phone（实测 11 位写法会撞 4 条）
SELECT CONCAT('N', LPAD(id, 10, '0')), CONCAT(nickname, '新'), NULL, CONCAT('+8619', LPAD(id, 9, '0')),
       gender, province, city, 1, 1, 0.00, JSON_ARRAY('新客'), NOW(), '增量测试新增', 0, NOW(), NOW()
FROM t_user WHERE id <= 20000;
SELECT '3.1 t_user 新增' AS `步骤`, ROW_COUNT() AS `影响行数`;

INSERT INTO t_order (order_no, user_id, goods_id, order_status, pay_status, pay_type, goods_price, discount_amount,
                    pay_amount, receiver_name, receiver_phone, receiver_province, receiver_city, receiver_address,
                    buyer_remark, pay_time, ship_time, finish_time, cancel_reason, is_deleted, created_at, updated_at)
SELECT CONCAT('N', LPAD(id, 11, '0')), user_id, goods_id, 1, 0, NULL, goods_price, 0.00, goods_price,
       receiver_name, receiver_phone, receiver_province, receiver_city, receiver_address, '增量测试新增',
       NULL, NULL, NULL, NULL, 0, NOW(), NOW(3)
FROM t_order WHERE id <= 10000;
SELECT '3.2 t_order 新增' AS `步骤`, ROW_COUNT() AS `影响行数`;

INSERT INTO t_goods (goods_no, goods_name, brand_id, category_id, price, original_price, condition_level, status,
                    cover_img, images, description, source, seller_user_id, weight_gram, is_deleted, created_at, updated_at)
SELECT CONCAT('N', LPAD(id, 10, '0')), goods_name, brand_id, category_id, price, original_price, 1, 1,
       cover_img, images, description, source, seller_user_id, weight_gram, 0, NOW(), NOW(3)
FROM t_goods WHERE id <= 5000;
SELECT '3.3 t_goods 新增' AS `步骤`, ROW_COUNT() AS `影响行数`;

INSERT INTO t_appraisal (appraisal_no, order_id, goods_id, user_id, appraisal_status, appraisal_result, appraiser_id,
                        appraisal_fee, report_no, barcode, images, conclusion, finished_at, created_at, updated_at)
SELECT CONCAT('N', LPAD(id, 11, '0')), order_id, goods_id, user_id, 1, NULL, NULL, 0.00, NULL, NULL, images, NULL,
       NULL, NOW(), NOW(3)
FROM t_appraisal WHERE id <= 5000;
SELECT '3.4 t_appraisal 新增' AS `步骤`, ROW_COUNT() AS `影响行数`;

INSERT INTO t_user_favorite (user_id, goods_id, fav_type, remark, created_at)
SELECT 900000 + user_id, goods_id, 1, '增量测试新增', NOW() FROM t_user_favorite WHERE user_id <= 2000;
SELECT '3.5 t_user_favorite 新增（联合主键）' AS `步骤`, ROW_COUNT() AS `影响行数`;

INSERT INTO t_app_feedback (user_id, content, client_ver, created_at)
SELECT DISTINCT user_id, '增量测试新增反馈', '5.5.0', NOW() FROM t_app_feedback ORDER BY user_id LIMIT 100;   -- 100 个不同用户各一条
SELECT '3.6 t_app_feedback 新增（无主键）' AS `步骤`, ROW_COUNT() AS `影响行数`;

INSERT INTO t_type_coverage (case_name, c_varchar, c_datetime3, c_json)
VALUES ('增量测试新增', 'new row', NOW(3), '{"src": "dml"}');
SELECT '3.7 t_type_coverage 新增' AS `步骤`, ROW_COUNT() AS `影响行数`;

-- ---------------------------------------------------------------------------
-- 4. 事务：多语句事务应整体同步；被回滚的不应出现在目标库
-- ---------------------------------------------------------------------------
START TRANSACTION;
UPDATE t_order SET buyer_remark = '事务内修改', updated_at = NOW(3) WHERE id BETWEEN 100000 AND 100500;
SET @u := ROW_COUNT();                       -- ROW_COUNT() 只保留到下一条语句，先存进变量
DELETE FROM t_goods WHERE id BETWEEN 300000 AND 300100;
SET @d := ROW_COUNT();
INSERT INTO t_app_feedback (user_id, content, client_ver, created_at) VALUES (1, '事务内新增', '5.5.0', NOW());
SET @i := ROW_COUNT();
COMMIT;
SELECT '4.1 多语句事务（UPDATE / DELETE / INSERT 各一条）' AS `步骤`, @u AS `改`, @d AS `删`, @i AS `增`;

START TRANSACTION;
UPDATE t_order SET buyer_remark = '这行被回滚了，不应该出现在目标库', updated_at = NOW(3) WHERE id BETWEEN 200000 AND 200100;
ROLLBACK;
SELECT '4.2 已回滚的事务（源库应为 0 行）' AS `步骤`, COUNT(*) AS `影响行数`
FROM t_order WHERE buyer_remark = '这行被回滚了，不应该出现在目标库';

-- ---------------------------------------------------------------------------
-- 5.（可选）DDL：加列 / 扩长 / 加索引
--    必须放在最后执行：任务若没开 DDL 同步，目标表会缺列，之后这张表的增量同步会报错
--    cdc-sync 任务里对应的开关是"DDL 同步"策略（同步 / 不同步 / 转换），确认开着再去掉注释
-- ---------------------------------------------------------------------------
-- ALTER TABLE t_order ADD COLUMN channel TINYINT NOT NULL DEFAULT 1 COMMENT '下单渠道 1App 2小程序 3PC' AFTER buyer_remark;
-- ALTER TABLE t_user MODIFY COLUMN remark VARCHAR(500) DEFAULT NULL COMMENT '备注（扩长）';
-- ALTER TABLE t_goods ADD KEY idx_status_price (status, price);

-- ---------------------------------------------------------------------------
-- 汇总：跑完后源库各表行数（03-verify.sql 里的行数应与此一致）
-- ---------------------------------------------------------------------------
SELECT 't_user' AS `表名`, COUNT(*) AS `行数` FROM t_user
UNION ALL SELECT 't_goods',          COUNT(*) FROM t_goods
UNION ALL SELECT 't_order',          COUNT(*) FROM t_order
UNION ALL SELECT 't_appraisal',      COUNT(*) FROM t_appraisal
UNION ALL SELECT 't_type_coverage',  COUNT(*) FROM t_type_coverage
UNION ALL SELECT 't_user_favorite',  COUNT(*) FROM t_user_favorite
UNION ALL SELECT 't_app_feedback',   COUNT(*) FROM t_app_feedback;
SELECT '结束' AS `步骤`, NOW(0) AS `时间`;
