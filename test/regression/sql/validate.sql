-- 造数质量自检：01 脚本跑完后，在【源库】执行。全部只读，不会改任何数据
--   第 2、3 节的数字应该全是 0；第 1 节的行数应与表头注释一致；其余是给人看的分布和抽样
--   跑过 02 / 04b / 05 之后再跑，第 3 节出现非 0 是正常的（那些脚本本来就在故意制造各种变更）
-- 第 8 节的体积、行数来自 information_schema，大批写入后要过一会儿才刷新，以 01 结尾的汇总为准
SET NAMES utf8mb4; SET SESSION time_zone = '+08:00'; USE cdc_regression;
-- 1 行数与主键范围
SELECT 't_user' AS `表`, COUNT(*) AS `行数`, MIN(id) AS `min_id`, MAX(id) AS `max_id` FROM t_user
UNION ALL SELECT 't_goods', COUNT(*), MIN(id), MAX(id) FROM t_goods
UNION ALL SELECT 't_order', COUNT(*), MIN(id), MAX(id) FROM t_order
UNION ALL SELECT 't_appraisal', COUNT(*), MIN(id), MAX(id) FROM t_appraisal
UNION ALL SELECT 't_type_coverage', COUNT(*), MIN(id), MAX(id) FROM t_type_coverage;
-- 2 关联完整性（全部应为 0）
SELECT 'order.user_id -> user 孤儿' AS `检查`, COUNT(*) AS `行数` FROM t_order o LEFT JOIN t_user u ON u.id = o.user_id WHERE u.id IS NULL
UNION ALL SELECT 'order.goods_id -> goods 孤儿', COUNT(*) FROM t_order o LEFT JOIN t_goods g ON g.id = o.goods_id WHERE g.id IS NULL
UNION ALL SELECT 'goods.seller -> user 孤儿', COUNT(*) FROM t_goods d LEFT JOIN t_user u ON u.id = d.seller_user_id WHERE u.id IS NULL
UNION ALL SELECT 'appraisal.order_id -> order 孤儿', COUNT(*) FROM t_appraisal a LEFT JOIN t_order o ON o.id = a.order_id WHERE o.id IS NULL
UNION ALL SELECT 'appraisal.goods_id -> goods 孤儿', COUNT(*) FROM t_appraisal a LEFT JOIN t_goods g ON g.id = a.goods_id WHERE g.id IS NULL
UNION ALL SELECT 'appraisal.user_id -> user 孤儿', COUNT(*) FROM t_appraisal a LEFT JOIN t_user u ON u.id = a.user_id WHERE u.id IS NULL;
-- 3 业务规则（全部应为 0）
SELECT 'pay_amount <> goods_price - discount' AS `检查`, COUNT(*) AS `行数` FROM t_order WHERE pay_amount <> goods_price - discount_amount
UNION ALL SELECT 'original_price < price', COUNT(*) FROM t_goods WHERE original_price < price
UNION ALL SELECT 'created_at 不在近 3 年内', COUNT(*) FROM t_order WHERE created_at < NOW() - INTERVAL 3 YEAR OR created_at > NOW() + INTERVAL 1 DAY
UNION ALL SELECT 'pay_time 早于 created_at', COUNT(*) FROM t_order WHERE pay_time < created_at
UNION ALL SELECT '未支付却有 pay_time', COUNT(*) FROM t_order WHERE pay_status = 0 AND pay_time IS NOT NULL
UNION ALL SELECT '已支付却没有 pay_time', COUNT(*) FROM t_order WHERE pay_status IN (1, 2) AND pay_time IS NULL
UNION ALL SELECT 'ship_time 早于 pay_time', COUNT(*) FROM t_order WHERE ship_time < pay_time
UNION ALL SELECT 'finish_time 早于 ship_time', COUNT(*) FROM t_order WHERE finish_time < ship_time
UNION ALL SELECT '已取消但 pay_status <> 0', COUNT(*) FROM t_order WHERE order_status = 5 AND pay_status <> 0
UNION ALL SELECT '已退款但 pay_status <> 2', COUNT(*) FROM t_order WHERE order_status = 7 AND pay_status <> 2
UNION ALL SELECT 'last_login 早于注册', COUNT(*) FROM t_user WHERE last_login_at < created_at
UNION ALL SELECT 'updated_at 早于 created_at', COUNT(*) FROM t_user WHERE updated_at < created_at
UNION ALL SELECT '未出结论却有结论值', COUNT(*) FROM t_appraisal WHERE appraisal_status < 3 AND (appraisal_result IS NOT NULL OR finished_at IS NOT NULL)
UNION ALL SELECT '未发货却有 ship_time', COUNT(*) FROM t_order WHERE order_status IN (1, 2, 5) AND ship_time IS NOT NULL
UNION ALL SELECT '未完成却有 finish_time', COUNT(*) FROM t_order WHERE order_status <> 4 AND finish_time IS NOT NULL
UNION ALL SELECT '已完成却没有 finish_time', COUNT(*) FROM t_order WHERE order_status = 4 AND finish_time IS NULL
UNION ALL SELECT '有 ship_time 却没有 pay_time', COUNT(*) FROM t_order WHERE ship_time IS NOT NULL AND pay_time IS NULL
UNION ALL SELECT 'updated_at 早于 created_at (order)', COUNT(*) FROM t_order WHERE updated_at < created_at
UNION ALL SELECT 'updated_at 早于 created_at (goods)', COUNT(*) FROM t_goods WHERE updated_at < created_at
UNION ALL SELECT 'finished_at 早于 created_at', COUNT(*) FROM t_appraisal WHERE finished_at < created_at
UNION ALL SELECT '未来时间: t_user', COUNT(*) FROM t_user WHERE GREATEST(created_at, updated_at, IFNULL(last_login_at, created_at)) > NOW()
UNION ALL SELECT '未来时间: t_goods', COUNT(*) FROM t_goods WHERE GREATEST(created_at, updated_at) > NOW()
UNION ALL SELECT '未来时间: t_order', COUNT(*) FROM t_order WHERE GREATEST(created_at, updated_at, IFNULL(pay_time, created_at), IFNULL(ship_time, created_at), IFNULL(finish_time, created_at)) > NOW()
UNION ALL SELECT '未来时间: t_appraisal', COUNT(*) FROM t_appraisal WHERE GREATEST(created_at, updated_at, IFNULL(finished_at, created_at)) > NOW()
UNION ALL SELECT '毫秒精度丢失: t_order.updated_at', COUNT(*) FROM t_order WHERE MICROSECOND(updated_at) % 1000 <> 0
UNION ALL SELECT '毫秒列落在整秒上: t_order.pay_time（约 2%，正常）', COUNT(*) FROM t_order WHERE pay_time IS NOT NULL AND MICROSECOND(pay_time) = 0;
-- 4 分布
SELECT order_status AS `订单状态`, COUNT(*) AS `行数`, ROUND(100 * COUNT(*) / (SELECT COUNT(*) FROM t_order), 1) AS `占比%` FROM t_order GROUP BY order_status ORDER BY 1;
SELECT level AS `会员等级`, COUNT(*) AS `行数` FROM t_user GROUP BY level ORDER BY 1;
SELECT province AS `省`, COUNT(*) AS `用户数` FROM t_user GROUP BY province ORDER BY 2 DESC LIMIT 5;
SET @brand := 'LV CHANEL GUCCI HERMES DIOR PRADA CELINE FENDI LOEWE BALENCIAGA BOTTEGA YSL COACH MK TORYBURCH BURBERRY MONCLER ROLEX OMEGA CARTIER TIFFANY VANCLEEF BVLGARI LONGCHAMP FERRAGAMO MCM GOYARD';   -- 与 01 脚本的字典一致
SET @category := '手提包 单肩包 双肩包 斜挎包 钱包 卡包 腰带 丝巾 围巾 腕表 手镯 项链 耳环 戒指 胸针 墨镜 鞋靴 帽子 服装 配饰';
SELECT brand_id, SUBSTRING_INDEX(SUBSTRING_INDEX(@brand, ' ', brand_id), ' ', -1) AS `品牌`, COUNT(*) AS `商品数`, ROUND(AVG(price)) AS `均价` FROM t_goods GROUP BY brand_id ORDER BY 1 LIMIT 8;
SELECT category_id, SUBSTRING_INDEX(SUBSTRING_INDEX(@category, ' ', category_id), ' ', -1) AS `类目名`, COUNT(*) AS `商品数` FROM t_goods GROUP BY category_id ORDER BY 1;
SELECT YEAR(created_at) AS `年`, COUNT(*) AS `订单数` FROM t_order GROUP BY 1 ORDER BY 1;
SELECT DATE_FORMAT(created_at, '%Y-%m') AS `月`, COUNT(*) AS `订单数` FROM t_order WHERE created_at >= NOW() - INTERVAL 3 MONTH GROUP BY 1 ORDER BY 1;
SELECT COUNT(*) AS `下单用户数`, MAX(c) AS `单用户最多订单`, ROUND(AVG(c), 1) AS `人均订单` FROM (SELECT user_id, COUNT(*) AS c FROM t_order GROUP BY user_id) x;
SELECT COUNT(*) AS `被购买商品数`, MAX(c) AS `单品最多订单` FROM (SELECT goods_id, COUNT(*) AS c FROM t_order GROUP BY goods_id) x;
SELECT MIN(price) AS `最低价`, ROUND(AVG(price)) AS `均价`, MAX(price) AS `最高价`, SUM(price < 5000) AS `低于5000的件数`, COUNT(*) AS `总件数` FROM t_goods;
-- 5 空值比例 / 文本长度
SELECT COUNT(*) AS `n`, SUM(real_name IS NULL) AS `real_name_NULL`, SUM(tags IS NULL) AS `tags_NULL`, SUM(last_login_at IS NULL) AS `last_login_NULL`, SUM(remark IS NOT NULL) AS `remark`, SUM(is_deleted = 1) AS `deleted` FROM t_user;
SELECT COUNT(*) AS `n`, SUM(images IS NULL) AS `images_NULL`, SUM(description IS NULL) AS `desc_NULL`, ROUND(AVG(CHAR_LENGTH(description))) AS `avg_desc`, MAX(CHAR_LENGTH(description)) AS `max_desc`, MAX(LENGTH(images)) AS `max_images_bytes`, SUM(weight_gram IS NULL) AS `weight_NULL` FROM t_goods;
SELECT COUNT(*) AS `n`, SUM(buyer_remark IS NULL) AS `remark_NULL`, SUM(pay_time IS NULL) AS `pay_time_NULL`, SUM(ship_time IS NULL) AS `ship_NULL`, SUM(finish_time IS NULL) AS `finish_NULL`, SUM(cancel_reason IS NOT NULL) AS `cancel_reason`, MAX(CHAR_LENGTH(receiver_address)) AS `max_addr` FROM t_order;
SELECT COUNT(*) AS `n`, SUM(barcode IS NULL) AS `barcode_NULL`, SUM(conclusion IS NULL) AS `concl_NULL`, ROUND(AVG(CHAR_LENGTH(conclusion))) AS `avg_concl`, MAX(CHAR_LENGTH(conclusion)) AS `max_concl`, SUM(appraisal_result IS NULL) AS `result_NULL` FROM t_appraisal;
SELECT appraisal_status AS `状态`, appraisal_result AS `结论`, COUNT(*) AS `n` FROM t_appraisal GROUP BY 1, 2 ORDER BY 1, 2;
-- 6 抽样
SELECT * FROM t_user WHERE id IN (1, 100000, 200000)\G
SELECT * FROM t_goods WHERE id IN (1, 400000)\G
SELECT * FROM t_order WHERE id IN (1, 5, 400000, 799998)\G
SELECT * FROM t_appraisal WHERE id IN (1, 600000)\G
SELECT * FROM t_type_coverage WHERE id IN (10, 11, 12, 13, 14, 15, 16, 17, 18, 19)\G
SELECT id, case_name, HEX(c_varchar) AS c_varchar_hex, HEX(c_tinytext) AS c_tinytext_hex, CHAR_LENGTH(c_varchar) AS v_len FROM t_type_coverage WHERE id IN (15, 19);
-- 7 特殊表
SELECT COUNT(*) AS `总行数`, COUNT(*) - COUNT(DISTINCT user_id, content, client_ver, created_at) AS `完全重复行` FROM t_app_feedback;
SELECT * FROM t_app_feedback ORDER BY created_at LIMIT 3;
SELECT * FROM t_user_favorite ORDER BY user_id, goods_id LIMIT 3;
SHOW CREATE TABLE t_user_favorite\G
-- 8 体积 / binlog
SELECT TABLE_NAME AS `表`, TABLE_ROWS AS `估算行数`, ROUND((DATA_LENGTH + INDEX_LENGTH) / 1024 / 1024) AS `MB` FROM information_schema.TABLES WHERE TABLE_SCHEMA = 'cdc_regression' ORDER BY 3 DESC;
SHOW BINARY LOGS;
