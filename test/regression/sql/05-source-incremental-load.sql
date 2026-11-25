-- =============================================================================
--  场景 2：在【源库】持续写入，看增量同步跟不跟得上、源库压力有多大 —— 在【源库】执行
-- =============================================================================
--  写入量（都是小事务，一共 10 个，最接近真实业务；每个事务 5 万行以内）：
--    新增用户 20 万行   t_user   id 1000001 ~ 1200000
--    更新用户 2 万行    t_user   id 1 ~ 20000 的 total_amount / remark / updated_at
--    新增商品 20 万行   t_goods  id 2000001 ~ 2200000（带 JSON 列，卖家是上面新增的用户）
--  用法：任务处于【运行】状态（全量结束、进入增量之后），在源库执行
--          mysql --default-character-set=utf8mb4 -h<源库地址> -u<账号> -p < 05-source-incremental-load.sql
--        同时在源库所在主机上看 CPU / 内存 / 磁盘（06-monitor-source.sql + README 里的系统命令）
--  注意：
--    1. 只能跑一次。开头会自检，库里已经有 01 之外的数据（跑过 02 或本脚本）就报错停下
--    2. 想放慢节奏、把压力拉长到几分钟，把下面 @pace 改成 1 ~ 5（每批之间睡几秒）
--    3. 全速跑大约 1 ~ 2 分钟。中途失败的话，已经提交的批次不会回滚，重来请先重跑 01
--    4. 生成规则和 01 一样：全部由行号算出来，不用 RAND()，不用 NOW() 当数据
-- =============================================================================
SET NAMES utf8mb4;
SET SESSION time_zone = '+08:00';
USE cdc_regression;

SET @t := NOW(0);      -- 本脚本所有时间列的基准，只取这一次
SET @pace := 0;        -- 每批之间睡几秒，0 = 全速

-- 自检：01 跑完后 t_user 最大 id 是 1000000、t_goods 是 2000000，多出来就说明跑过别的脚本
SET @extra := (SELECT COUNT(*) FROM t_user WHERE id > 1000000) + (SELECT COUNT(*) FROM t_goods WHERE id > 2000000);
SET @sql := IF(@extra = 0, 'SELECT ''自检通过'' AS `结果`',
               'SELECT * FROM 自检未通过_库里已有01之外的数据_请先重跑01脚本');
PREPARE chk FROM @sql;
EXECUTE chk;
DEALLOCATE PREPARE chk;

-- 行号在每条 INSERT 里用内联的数字表拼出来：不需要辅助表，也不会多出要被同步的对象

SET autocommit = 0;
SELECT '开始' AS `步骤`, NOW(0) AS `时间`;

-- ======================= 第 1 步：新增 100 万用户 =======================
-- 用户 第 1/4 批：id 1000001 ~ 1050000
INSERT INTO t_user (id, user_no, nickname, real_name, phone, gender, province, city, level, status,
                    total_amount, tags, last_login_at, remark, is_deleted, created_at, updated_at)
SELECT 1000001 + i,
       CONCAT('U', LPAD(1000001 + i, 10, '0')),
       CONCAT('增量用户 ', 1000001 + i),
       IF(i % 10 = 0, NULL, CONCAT('用户', i)),                                      -- 约 10% 为 NULL
       CONCAT('+86139', LPAD(i, 8, '0')),                                            -- 带国家码，和 01 的 11 位号码不会撞唯一键
       1 + i % 2,
       ELT(1 + i DIV 1000 % 10, '北京市', '上海市', '广东省', '浙江省', '江苏省', '四川省', '湖北省', '河南省', '山东省', '福建省'),
       ELT(1 + i DIV 1000 % 10, '北京市', '上海市', '深圳市', '杭州市', '南京市', '成都市', '武汉市', '郑州市', '济南市', '福州市'),
       CASE WHEN i % 100 < 70 THEN 1 WHEN i % 100 < 95 THEN 2 ELSE 3 END,
       1,
       ROUND(i % 500000 / 100, 2),
       IF(i % 3 = 0, NULL, JSON_ARRAY(ELT(1 + i % 8, '高净值', '价格敏感', '新客', '老客', '收藏家', '高频', '复购', '沉睡'), ELT(1 + i DIV 8 % 8, '高净值', '价格敏感', '新客', '老客', '收藏家', '高频', '复购', '沉睡'))),
       DATE_SUB(CAST(@t AS DATETIME), INTERVAL i % 2592000 SECOND),
       '增量写入测试数据',
       0,
       DATE_SUB(CAST(@t AS DATETIME), INTERVAL i % 7776000 SECOND),                                                                            -- 注册：90 天内
       DATE_SUB(CAST(@t AS DATETIME), INTERVAL i % 2592000 SECOND)                                                                             -- 最后登录：30 天内，晚于注册
FROM (SELECT 0 + o.n + t.n * 10 + h.n * 100 + th.n * 1000 + e.n * 10000 AS i
             FROM (SELECT 0 n UNION ALL SELECT 1 n UNION ALL SELECT 2 n UNION ALL SELECT 3 n UNION ALL SELECT 4 n UNION ALL SELECT 5 n UNION ALL SELECT 6 n UNION ALL SELECT 7 n UNION ALL SELECT 8 n UNION ALL SELECT 9 n) o, (SELECT 0 n UNION ALL SELECT 1 n UNION ALL SELECT 2 n UNION ALL SELECT 3 n UNION ALL SELECT 4 n UNION ALL SELECT 5 n UNION ALL SELECT 6 n UNION ALL SELECT 7 n UNION ALL SELECT 8 n UNION ALL SELECT 9 n) t, (SELECT 0 n UNION ALL SELECT 1 n UNION ALL SELECT 2 n UNION ALL SELECT 3 n UNION ALL SELECT 4 n UNION ALL SELECT 5 n UNION ALL SELECT 6 n UNION ALL SELECT 7 n UNION ALL SELECT 8 n UNION ALL SELECT 9 n) h, (SELECT 0 n UNION ALL SELECT 1 n UNION ALL SELECT 2 n UNION ALL SELECT 3 n UNION ALL SELECT 4 n UNION ALL SELECT 5 n UNION ALL SELECT 6 n UNION ALL SELECT 7 n UNION ALL SELECT 8 n UNION ALL SELECT 9 n) th, (SELECT 0 n UNION ALL SELECT 1 n UNION ALL SELECT 2 n UNION ALL SELECT 3 n UNION ALL SELECT 4 n UNION ALL SELECT 5 n UNION ALL SELECT 6 n UNION ALL SELECT 7 n UNION ALL SELECT 8 n UNION ALL SELECT 9 n) e
             WHERE e.n < 5) x
ORDER BY i;                                                                   -- 按主键顺序插入：乱序插入会让页从中间分裂，表空间涨到 3 倍以上
SELECT '用户' AS `步骤`, 1 AS `批次`, ROW_COUNT() AS `行数`, NOW(0) AS `时间`, @pace AS `间隔秒`;
COMMIT;

-- 用户 第 2/4 批：id 1050001 ~ 1100000
INSERT INTO t_user (id, user_no, nickname, real_name, phone, gender, province, city, level, status,
                    total_amount, tags, last_login_at, remark, is_deleted, created_at, updated_at)
SELECT 1050001 + i,
       CONCAT('U', LPAD(1050001 + i, 10, '0')),
       CONCAT('增量用户 ', 1050001 + i),
       IF(i % 10 = 0, NULL, CONCAT('用户', i)),                                      -- 约 10% 为 NULL
       CONCAT('+86139', LPAD(i, 8, '0')),                                            -- 带国家码，和 01 的 11 位号码不会撞唯一键
       1 + i % 2,
       ELT(1 + i DIV 1000 % 10, '北京市', '上海市', '广东省', '浙江省', '江苏省', '四川省', '湖北省', '河南省', '山东省', '福建省'),
       ELT(1 + i DIV 1000 % 10, '北京市', '上海市', '深圳市', '杭州市', '南京市', '成都市', '武汉市', '郑州市', '济南市', '福州市'),
       CASE WHEN i % 100 < 70 THEN 1 WHEN i % 100 < 95 THEN 2 ELSE 3 END,
       1,
       ROUND(i % 500000 / 100, 2),
       IF(i % 3 = 0, NULL, JSON_ARRAY(ELT(1 + i % 8, '高净值', '价格敏感', '新客', '老客', '收藏家', '高频', '复购', '沉睡'), ELT(1 + i DIV 8 % 8, '高净值', '价格敏感', '新客', '老客', '收藏家', '高频', '复购', '沉睡'))),
       DATE_SUB(CAST(@t AS DATETIME), INTERVAL i % 2592000 SECOND),
       '增量写入测试数据',
       0,
       DATE_SUB(CAST(@t AS DATETIME), INTERVAL i % 7776000 SECOND),                                                                            -- 注册：90 天内
       DATE_SUB(CAST(@t AS DATETIME), INTERVAL i % 2592000 SECOND)                                                                             -- 最后登录：30 天内，晚于注册
FROM (SELECT 50000 + o.n + t.n * 10 + h.n * 100 + th.n * 1000 + e.n * 10000 AS i
             FROM (SELECT 0 n UNION ALL SELECT 1 n UNION ALL SELECT 2 n UNION ALL SELECT 3 n UNION ALL SELECT 4 n UNION ALL SELECT 5 n UNION ALL SELECT 6 n UNION ALL SELECT 7 n UNION ALL SELECT 8 n UNION ALL SELECT 9 n) o, (SELECT 0 n UNION ALL SELECT 1 n UNION ALL SELECT 2 n UNION ALL SELECT 3 n UNION ALL SELECT 4 n UNION ALL SELECT 5 n UNION ALL SELECT 6 n UNION ALL SELECT 7 n UNION ALL SELECT 8 n UNION ALL SELECT 9 n) t, (SELECT 0 n UNION ALL SELECT 1 n UNION ALL SELECT 2 n UNION ALL SELECT 3 n UNION ALL SELECT 4 n UNION ALL SELECT 5 n UNION ALL SELECT 6 n UNION ALL SELECT 7 n UNION ALL SELECT 8 n UNION ALL SELECT 9 n) h, (SELECT 0 n UNION ALL SELECT 1 n UNION ALL SELECT 2 n UNION ALL SELECT 3 n UNION ALL SELECT 4 n UNION ALL SELECT 5 n UNION ALL SELECT 6 n UNION ALL SELECT 7 n UNION ALL SELECT 8 n UNION ALL SELECT 9 n) th, (SELECT 0 n UNION ALL SELECT 1 n UNION ALL SELECT 2 n UNION ALL SELECT 3 n UNION ALL SELECT 4 n UNION ALL SELECT 5 n UNION ALL SELECT 6 n UNION ALL SELECT 7 n UNION ALL SELECT 8 n UNION ALL SELECT 9 n) e
             WHERE e.n < 5) x
ORDER BY i;                                                                   -- 按主键顺序插入：乱序插入会让页从中间分裂，表空间涨到 3 倍以上
SELECT '用户' AS `步骤`, 2 AS `批次`, ROW_COUNT() AS `行数`, NOW(0) AS `时间`, @pace AS `间隔秒`;
COMMIT;

-- 用户 第 3/4 批：id 1100001 ~ 1150000
INSERT INTO t_user (id, user_no, nickname, real_name, phone, gender, province, city, level, status,
                    total_amount, tags, last_login_at, remark, is_deleted, created_at, updated_at)
SELECT 1100001 + i,
       CONCAT('U', LPAD(1100001 + i, 10, '0')),
       CONCAT('增量用户 ', 1100001 + i),
       IF(i % 10 = 0, NULL, CONCAT('用户', i)),                                      -- 约 10% 为 NULL
       CONCAT('+86139', LPAD(i, 8, '0')),                                            -- 带国家码，和 01 的 11 位号码不会撞唯一键
       1 + i % 2,
       ELT(1 + i DIV 1000 % 10, '北京市', '上海市', '广东省', '浙江省', '江苏省', '四川省', '湖北省', '河南省', '山东省', '福建省'),
       ELT(1 + i DIV 1000 % 10, '北京市', '上海市', '深圳市', '杭州市', '南京市', '成都市', '武汉市', '郑州市', '济南市', '福州市'),
       CASE WHEN i % 100 < 70 THEN 1 WHEN i % 100 < 95 THEN 2 ELSE 3 END,
       1,
       ROUND(i % 500000 / 100, 2),
       IF(i % 3 = 0, NULL, JSON_ARRAY(ELT(1 + i % 8, '高净值', '价格敏感', '新客', '老客', '收藏家', '高频', '复购', '沉睡'), ELT(1 + i DIV 8 % 8, '高净值', '价格敏感', '新客', '老客', '收藏家', '高频', '复购', '沉睡'))),
       DATE_SUB(CAST(@t AS DATETIME), INTERVAL i % 2592000 SECOND),
       '增量写入测试数据',
       0,
       DATE_SUB(CAST(@t AS DATETIME), INTERVAL i % 7776000 SECOND),                                                                            -- 注册：90 天内
       DATE_SUB(CAST(@t AS DATETIME), INTERVAL i % 2592000 SECOND)                                                                             -- 最后登录：30 天内，晚于注册
FROM (SELECT 100000 + o.n + t.n * 10 + h.n * 100 + th.n * 1000 + e.n * 10000 AS i
             FROM (SELECT 0 n UNION ALL SELECT 1 n UNION ALL SELECT 2 n UNION ALL SELECT 3 n UNION ALL SELECT 4 n UNION ALL SELECT 5 n UNION ALL SELECT 6 n UNION ALL SELECT 7 n UNION ALL SELECT 8 n UNION ALL SELECT 9 n) o, (SELECT 0 n UNION ALL SELECT 1 n UNION ALL SELECT 2 n UNION ALL SELECT 3 n UNION ALL SELECT 4 n UNION ALL SELECT 5 n UNION ALL SELECT 6 n UNION ALL SELECT 7 n UNION ALL SELECT 8 n UNION ALL SELECT 9 n) t, (SELECT 0 n UNION ALL SELECT 1 n UNION ALL SELECT 2 n UNION ALL SELECT 3 n UNION ALL SELECT 4 n UNION ALL SELECT 5 n UNION ALL SELECT 6 n UNION ALL SELECT 7 n UNION ALL SELECT 8 n UNION ALL SELECT 9 n) h, (SELECT 0 n UNION ALL SELECT 1 n UNION ALL SELECT 2 n UNION ALL SELECT 3 n UNION ALL SELECT 4 n UNION ALL SELECT 5 n UNION ALL SELECT 6 n UNION ALL SELECT 7 n UNION ALL SELECT 8 n UNION ALL SELECT 9 n) th, (SELECT 0 n UNION ALL SELECT 1 n UNION ALL SELECT 2 n UNION ALL SELECT 3 n UNION ALL SELECT 4 n UNION ALL SELECT 5 n UNION ALL SELECT 6 n UNION ALL SELECT 7 n UNION ALL SELECT 8 n UNION ALL SELECT 9 n) e
             WHERE e.n < 5) x
ORDER BY i;                                                                   -- 按主键顺序插入：乱序插入会让页从中间分裂，表空间涨到 3 倍以上
SELECT '用户' AS `步骤`, 3 AS `批次`, ROW_COUNT() AS `行数`, NOW(0) AS `时间`, @pace AS `间隔秒`;
COMMIT;

-- 用户 第 4/4 批：id 1150001 ~ 1200000
INSERT INTO t_user (id, user_no, nickname, real_name, phone, gender, province, city, level, status,
                    total_amount, tags, last_login_at, remark, is_deleted, created_at, updated_at)
SELECT 1150001 + i,
       CONCAT('U', LPAD(1150001 + i, 10, '0')),
       CONCAT('增量用户 ', 1150001 + i),
       IF(i % 10 = 0, NULL, CONCAT('用户', i)),                                      -- 约 10% 为 NULL
       CONCAT('+86139', LPAD(i, 8, '0')),                                            -- 带国家码，和 01 的 11 位号码不会撞唯一键
       1 + i % 2,
       ELT(1 + i DIV 1000 % 10, '北京市', '上海市', '广东省', '浙江省', '江苏省', '四川省', '湖北省', '河南省', '山东省', '福建省'),
       ELT(1 + i DIV 1000 % 10, '北京市', '上海市', '深圳市', '杭州市', '南京市', '成都市', '武汉市', '郑州市', '济南市', '福州市'),
       CASE WHEN i % 100 < 70 THEN 1 WHEN i % 100 < 95 THEN 2 ELSE 3 END,
       1,
       ROUND(i % 500000 / 100, 2),
       IF(i % 3 = 0, NULL, JSON_ARRAY(ELT(1 + i % 8, '高净值', '价格敏感', '新客', '老客', '收藏家', '高频', '复购', '沉睡'), ELT(1 + i DIV 8 % 8, '高净值', '价格敏感', '新客', '老客', '收藏家', '高频', '复购', '沉睡'))),
       DATE_SUB(CAST(@t AS DATETIME), INTERVAL i % 2592000 SECOND),
       '增量写入测试数据',
       0,
       DATE_SUB(CAST(@t AS DATETIME), INTERVAL i % 7776000 SECOND),                                                                            -- 注册：90 天内
       DATE_SUB(CAST(@t AS DATETIME), INTERVAL i % 2592000 SECOND)                                                                             -- 最后登录：30 天内，晚于注册
FROM (SELECT 150000 + o.n + t.n * 10 + h.n * 100 + th.n * 1000 + e.n * 10000 AS i
             FROM (SELECT 0 n UNION ALL SELECT 1 n UNION ALL SELECT 2 n UNION ALL SELECT 3 n UNION ALL SELECT 4 n UNION ALL SELECT 5 n UNION ALL SELECT 6 n UNION ALL SELECT 7 n UNION ALL SELECT 8 n UNION ALL SELECT 9 n) o, (SELECT 0 n UNION ALL SELECT 1 n UNION ALL SELECT 2 n UNION ALL SELECT 3 n UNION ALL SELECT 4 n UNION ALL SELECT 5 n UNION ALL SELECT 6 n UNION ALL SELECT 7 n UNION ALL SELECT 8 n UNION ALL SELECT 9 n) t, (SELECT 0 n UNION ALL SELECT 1 n UNION ALL SELECT 2 n UNION ALL SELECT 3 n UNION ALL SELECT 4 n UNION ALL SELECT 5 n UNION ALL SELECT 6 n UNION ALL SELECT 7 n UNION ALL SELECT 8 n UNION ALL SELECT 9 n) h, (SELECT 0 n UNION ALL SELECT 1 n UNION ALL SELECT 2 n UNION ALL SELECT 3 n UNION ALL SELECT 4 n UNION ALL SELECT 5 n UNION ALL SELECT 6 n UNION ALL SELECT 7 n UNION ALL SELECT 8 n UNION ALL SELECT 9 n) th, (SELECT 0 n UNION ALL SELECT 1 n UNION ALL SELECT 2 n UNION ALL SELECT 3 n UNION ALL SELECT 4 n UNION ALL SELECT 5 n UNION ALL SELECT 6 n UNION ALL SELECT 7 n UNION ALL SELECT 8 n UNION ALL SELECT 9 n) e
             WHERE e.n < 5) x
ORDER BY i;                                                                   -- 按主键顺序插入：乱序插入会让页从中间分裂，表空间涨到 3 倍以上
SELECT '用户' AS `步骤`, 4 AS `批次`, ROW_COUNT() AS `行数`, NOW(0) AS `时间`, @pace AS `间隔秒`;
COMMIT;

-- ======================= 第 2 步：更新 id 1 ~ 100000 的用户 =======================
-- 更新 第 1/2 批：id 1 ~ 10000
UPDATE t_user
SET total_amount = total_amount + (id * 7919) % 10000 + (id % 100) / 100,       -- 由 id 算出，重跑结果一样
    updated_at = CAST(@t AS DATETIME),
    remark = CONCAT(IFNULL(remark, ''), ' [增量更新]')
WHERE id BETWEEN 1 AND 10000;
SELECT '更新' AS `步骤`, 1 AS `批次`, ROW_COUNT() AS `行数`, NOW(0) AS `时间`, @pace AS `间隔秒`;
COMMIT;

-- 更新 第 2/2 批：id 10001 ~ 20000
UPDATE t_user
SET total_amount = total_amount + (id * 7919) % 10000 + (id % 100) / 100,       -- 由 id 算出，重跑结果一样
    updated_at = CAST(@t AS DATETIME),
    remark = CONCAT(IFNULL(remark, ''), ' [增量更新]')
WHERE id BETWEEN 10001 AND 20000;
SELECT '更新' AS `步骤`, 2 AS `批次`, ROW_COUNT() AS `行数`, NOW(0) AS `时间`, @pace AS `间隔秒`;
COMMIT;

-- ======================= 第 3 步：新增 100 万商品 =======================
-- 商品 第 1/4 批：id 2000001 ~ 2050000
INSERT INTO t_goods (id, goods_no, goods_name, brand_id, category_id, price, original_price, condition_level,
                     status, cover_img, images, description, source, seller_user_id, weight_gram, is_deleted,
                     created_at, updated_at)
SELECT 2000001 + i,
       CONCAT('G', LPAD(2000001 + i, 10, '0')),
       CONCAT('增量商品 ', 2000001 + i),
       1 + i % 28,                                                                    -- 01 脚本里一共 28 个品牌、20 个类目
       1 + i % 20,
       ROUND(199 + (i * 7919) % 298000 + (i % 100) / 100, 2),
       ROUND((199 + (i * 7919) % 298000 + (i % 100) / 100) * 1.35, 2),
       1 + i % 5,
       1 + i % 4,
       CONCAT('https://img.example.com/goods/inc/', 2000001 + i, '.jpg'),
       IF(i % 10 = 0, NULL, JSON_ARRAY(CONCAT('https://img.example.com/goods/inc/', 2000001 + i, '_1.jpg'), CONCAT('https://img.example.com/goods/inc/', 2000001 + i, '_2.jpg'), CONCAT('https://img.example.com/goods/inc/', 2000001 + i, '_3.jpg'))),
       '增量写入测试商品，中古奢侈品，支持鉴定。',
       1 + i % 3,
       1000001 + i,                                                                         -- 卖家 = 同序号的新用户
       200 + i % 3000,
       0,
       DATE_SUB(CAST(@t AS DATETIME), INTERVAL i % 2592000 SECOND),
       DATE_SUB(CAST(@t AS DATETIME), INTERVAL i % 86400 SECOND)
FROM (SELECT 0 + o.n + t.n * 10 + h.n * 100 + th.n * 1000 + e.n * 10000 AS i
             FROM (SELECT 0 n UNION ALL SELECT 1 n UNION ALL SELECT 2 n UNION ALL SELECT 3 n UNION ALL SELECT 4 n UNION ALL SELECT 5 n UNION ALL SELECT 6 n UNION ALL SELECT 7 n UNION ALL SELECT 8 n UNION ALL SELECT 9 n) o, (SELECT 0 n UNION ALL SELECT 1 n UNION ALL SELECT 2 n UNION ALL SELECT 3 n UNION ALL SELECT 4 n UNION ALL SELECT 5 n UNION ALL SELECT 6 n UNION ALL SELECT 7 n UNION ALL SELECT 8 n UNION ALL SELECT 9 n) t, (SELECT 0 n UNION ALL SELECT 1 n UNION ALL SELECT 2 n UNION ALL SELECT 3 n UNION ALL SELECT 4 n UNION ALL SELECT 5 n UNION ALL SELECT 6 n UNION ALL SELECT 7 n UNION ALL SELECT 8 n UNION ALL SELECT 9 n) h, (SELECT 0 n UNION ALL SELECT 1 n UNION ALL SELECT 2 n UNION ALL SELECT 3 n UNION ALL SELECT 4 n UNION ALL SELECT 5 n UNION ALL SELECT 6 n UNION ALL SELECT 7 n UNION ALL SELECT 8 n UNION ALL SELECT 9 n) th, (SELECT 0 n UNION ALL SELECT 1 n UNION ALL SELECT 2 n UNION ALL SELECT 3 n UNION ALL SELECT 4 n UNION ALL SELECT 5 n UNION ALL SELECT 6 n UNION ALL SELECT 7 n UNION ALL SELECT 8 n UNION ALL SELECT 9 n) e
             WHERE e.n < 5) x
ORDER BY i;                                                                   -- 按主键顺序插入：乱序插入会让页从中间分裂，表空间涨到 3 倍以上
SELECT '商品' AS `步骤`, 1 AS `批次`, ROW_COUNT() AS `行数`, NOW(0) AS `时间`, @pace AS `间隔秒`;
COMMIT;

-- 商品 第 2/4 批：id 2050001 ~ 2100000
INSERT INTO t_goods (id, goods_no, goods_name, brand_id, category_id, price, original_price, condition_level,
                     status, cover_img, images, description, source, seller_user_id, weight_gram, is_deleted,
                     created_at, updated_at)
SELECT 2050001 + i,
       CONCAT('G', LPAD(2050001 + i, 10, '0')),
       CONCAT('增量商品 ', 2050001 + i),
       1 + i % 28,                                                                    -- 01 脚本里一共 28 个品牌、20 个类目
       1 + i % 20,
       ROUND(199 + (i * 7919) % 298000 + (i % 100) / 100, 2),
       ROUND((199 + (i * 7919) % 298000 + (i % 100) / 100) * 1.35, 2),
       1 + i % 5,
       1 + i % 4,
       CONCAT('https://img.example.com/goods/inc/', 2050001 + i, '.jpg'),
       IF(i % 10 = 0, NULL, JSON_ARRAY(CONCAT('https://img.example.com/goods/inc/', 2050001 + i, '_1.jpg'), CONCAT('https://img.example.com/goods/inc/', 2050001 + i, '_2.jpg'), CONCAT('https://img.example.com/goods/inc/', 2050001 + i, '_3.jpg'))),
       '增量写入测试商品，中古奢侈品，支持鉴定。',
       1 + i % 3,
       1050001 + i,                                                                         -- 卖家 = 同序号的新用户
       200 + i % 3000,
       0,
       DATE_SUB(CAST(@t AS DATETIME), INTERVAL i % 2592000 SECOND),
       DATE_SUB(CAST(@t AS DATETIME), INTERVAL i % 86400 SECOND)
FROM (SELECT 50000 + o.n + t.n * 10 + h.n * 100 + th.n * 1000 + e.n * 10000 AS i
             FROM (SELECT 0 n UNION ALL SELECT 1 n UNION ALL SELECT 2 n UNION ALL SELECT 3 n UNION ALL SELECT 4 n UNION ALL SELECT 5 n UNION ALL SELECT 6 n UNION ALL SELECT 7 n UNION ALL SELECT 8 n UNION ALL SELECT 9 n) o, (SELECT 0 n UNION ALL SELECT 1 n UNION ALL SELECT 2 n UNION ALL SELECT 3 n UNION ALL SELECT 4 n UNION ALL SELECT 5 n UNION ALL SELECT 6 n UNION ALL SELECT 7 n UNION ALL SELECT 8 n UNION ALL SELECT 9 n) t, (SELECT 0 n UNION ALL SELECT 1 n UNION ALL SELECT 2 n UNION ALL SELECT 3 n UNION ALL SELECT 4 n UNION ALL SELECT 5 n UNION ALL SELECT 6 n UNION ALL SELECT 7 n UNION ALL SELECT 8 n UNION ALL SELECT 9 n) h, (SELECT 0 n UNION ALL SELECT 1 n UNION ALL SELECT 2 n UNION ALL SELECT 3 n UNION ALL SELECT 4 n UNION ALL SELECT 5 n UNION ALL SELECT 6 n UNION ALL SELECT 7 n UNION ALL SELECT 8 n UNION ALL SELECT 9 n) th, (SELECT 0 n UNION ALL SELECT 1 n UNION ALL SELECT 2 n UNION ALL SELECT 3 n UNION ALL SELECT 4 n UNION ALL SELECT 5 n UNION ALL SELECT 6 n UNION ALL SELECT 7 n UNION ALL SELECT 8 n UNION ALL SELECT 9 n) e
             WHERE e.n < 5) x
ORDER BY i;                                                                   -- 按主键顺序插入：乱序插入会让页从中间分裂，表空间涨到 3 倍以上
SELECT '商品' AS `步骤`, 2 AS `批次`, ROW_COUNT() AS `行数`, NOW(0) AS `时间`, @pace AS `间隔秒`;
COMMIT;

-- 商品 第 3/4 批：id 2100001 ~ 2150000
INSERT INTO t_goods (id, goods_no, goods_name, brand_id, category_id, price, original_price, condition_level,
                     status, cover_img, images, description, source, seller_user_id, weight_gram, is_deleted,
                     created_at, updated_at)
SELECT 2100001 + i,
       CONCAT('G', LPAD(2100001 + i, 10, '0')),
       CONCAT('增量商品 ', 2100001 + i),
       1 + i % 28,                                                                    -- 01 脚本里一共 28 个品牌、20 个类目
       1 + i % 20,
       ROUND(199 + (i * 7919) % 298000 + (i % 100) / 100, 2),
       ROUND((199 + (i * 7919) % 298000 + (i % 100) / 100) * 1.35, 2),
       1 + i % 5,
       1 + i % 4,
       CONCAT('https://img.example.com/goods/inc/', 2100001 + i, '.jpg'),
       IF(i % 10 = 0, NULL, JSON_ARRAY(CONCAT('https://img.example.com/goods/inc/', 2100001 + i, '_1.jpg'), CONCAT('https://img.example.com/goods/inc/', 2100001 + i, '_2.jpg'), CONCAT('https://img.example.com/goods/inc/', 2100001 + i, '_3.jpg'))),
       '增量写入测试商品，中古奢侈品，支持鉴定。',
       1 + i % 3,
       1100001 + i,                                                                         -- 卖家 = 同序号的新用户
       200 + i % 3000,
       0,
       DATE_SUB(CAST(@t AS DATETIME), INTERVAL i % 2592000 SECOND),
       DATE_SUB(CAST(@t AS DATETIME), INTERVAL i % 86400 SECOND)
FROM (SELECT 100000 + o.n + t.n * 10 + h.n * 100 + th.n * 1000 + e.n * 10000 AS i
             FROM (SELECT 0 n UNION ALL SELECT 1 n UNION ALL SELECT 2 n UNION ALL SELECT 3 n UNION ALL SELECT 4 n UNION ALL SELECT 5 n UNION ALL SELECT 6 n UNION ALL SELECT 7 n UNION ALL SELECT 8 n UNION ALL SELECT 9 n) o, (SELECT 0 n UNION ALL SELECT 1 n UNION ALL SELECT 2 n UNION ALL SELECT 3 n UNION ALL SELECT 4 n UNION ALL SELECT 5 n UNION ALL SELECT 6 n UNION ALL SELECT 7 n UNION ALL SELECT 8 n UNION ALL SELECT 9 n) t, (SELECT 0 n UNION ALL SELECT 1 n UNION ALL SELECT 2 n UNION ALL SELECT 3 n UNION ALL SELECT 4 n UNION ALL SELECT 5 n UNION ALL SELECT 6 n UNION ALL SELECT 7 n UNION ALL SELECT 8 n UNION ALL SELECT 9 n) h, (SELECT 0 n UNION ALL SELECT 1 n UNION ALL SELECT 2 n UNION ALL SELECT 3 n UNION ALL SELECT 4 n UNION ALL SELECT 5 n UNION ALL SELECT 6 n UNION ALL SELECT 7 n UNION ALL SELECT 8 n UNION ALL SELECT 9 n) th, (SELECT 0 n UNION ALL SELECT 1 n UNION ALL SELECT 2 n UNION ALL SELECT 3 n UNION ALL SELECT 4 n UNION ALL SELECT 5 n UNION ALL SELECT 6 n UNION ALL SELECT 7 n UNION ALL SELECT 8 n UNION ALL SELECT 9 n) e
             WHERE e.n < 5) x
ORDER BY i;                                                                   -- 按主键顺序插入：乱序插入会让页从中间分裂，表空间涨到 3 倍以上
SELECT '商品' AS `步骤`, 3 AS `批次`, ROW_COUNT() AS `行数`, NOW(0) AS `时间`, @pace AS `间隔秒`;
COMMIT;

-- 商品 第 4/4 批：id 2150001 ~ 2200000
INSERT INTO t_goods (id, goods_no, goods_name, brand_id, category_id, price, original_price, condition_level,
                     status, cover_img, images, description, source, seller_user_id, weight_gram, is_deleted,
                     created_at, updated_at)
SELECT 2150001 + i,
       CONCAT('G', LPAD(2150001 + i, 10, '0')),
       CONCAT('增量商品 ', 2150001 + i),
       1 + i % 28,                                                                    -- 01 脚本里一共 28 个品牌、20 个类目
       1 + i % 20,
       ROUND(199 + (i * 7919) % 298000 + (i % 100) / 100, 2),
       ROUND((199 + (i * 7919) % 298000 + (i % 100) / 100) * 1.35, 2),
       1 + i % 5,
       1 + i % 4,
       CONCAT('https://img.example.com/goods/inc/', 2150001 + i, '.jpg'),
       IF(i % 10 = 0, NULL, JSON_ARRAY(CONCAT('https://img.example.com/goods/inc/', 2150001 + i, '_1.jpg'), CONCAT('https://img.example.com/goods/inc/', 2150001 + i, '_2.jpg'), CONCAT('https://img.example.com/goods/inc/', 2150001 + i, '_3.jpg'))),
       '增量写入测试商品，中古奢侈品，支持鉴定。',
       1 + i % 3,
       1150001 + i,                                                                         -- 卖家 = 同序号的新用户
       200 + i % 3000,
       0,
       DATE_SUB(CAST(@t AS DATETIME), INTERVAL i % 2592000 SECOND),
       DATE_SUB(CAST(@t AS DATETIME), INTERVAL i % 86400 SECOND)
FROM (SELECT 150000 + o.n + t.n * 10 + h.n * 100 + th.n * 1000 + e.n * 10000 AS i
             FROM (SELECT 0 n UNION ALL SELECT 1 n UNION ALL SELECT 2 n UNION ALL SELECT 3 n UNION ALL SELECT 4 n UNION ALL SELECT 5 n UNION ALL SELECT 6 n UNION ALL SELECT 7 n UNION ALL SELECT 8 n UNION ALL SELECT 9 n) o, (SELECT 0 n UNION ALL SELECT 1 n UNION ALL SELECT 2 n UNION ALL SELECT 3 n UNION ALL SELECT 4 n UNION ALL SELECT 5 n UNION ALL SELECT 6 n UNION ALL SELECT 7 n UNION ALL SELECT 8 n UNION ALL SELECT 9 n) t, (SELECT 0 n UNION ALL SELECT 1 n UNION ALL SELECT 2 n UNION ALL SELECT 3 n UNION ALL SELECT 4 n UNION ALL SELECT 5 n UNION ALL SELECT 6 n UNION ALL SELECT 7 n UNION ALL SELECT 8 n UNION ALL SELECT 9 n) h, (SELECT 0 n UNION ALL SELECT 1 n UNION ALL SELECT 2 n UNION ALL SELECT 3 n UNION ALL SELECT 4 n UNION ALL SELECT 5 n UNION ALL SELECT 6 n UNION ALL SELECT 7 n UNION ALL SELECT 8 n UNION ALL SELECT 9 n) th, (SELECT 0 n UNION ALL SELECT 1 n UNION ALL SELECT 2 n UNION ALL SELECT 3 n UNION ALL SELECT 4 n UNION ALL SELECT 5 n UNION ALL SELECT 6 n UNION ALL SELECT 7 n UNION ALL SELECT 8 n UNION ALL SELECT 9 n) e
             WHERE e.n < 5) x
ORDER BY i;                                                                   -- 按主键顺序插入：乱序插入会让页从中间分裂，表空间涨到 3 倍以上
SELECT '商品' AS `步骤`, 4 AS `批次`, ROW_COUNT() AS `行数`, NOW(0) AS `时间`, @pace AS `间隔秒`;
COMMIT;
SET autocommit = 1;

-- 汇总（全部跑完后的行数；目标库同步追平后应该一模一样，用 03-verify.sql 核对）
SELECT 't_user' AS `表名`, COUNT(*) AS `行数`, SUM(id > 1000000) AS `新增行`, SUM(remark LIKE '%增量更新%') AS `更新行`
FROM t_user
UNION ALL
SELECT 't_goods', COUNT(*), SUM(id > 2000000), SUM(description LIKE '增量写入%')
FROM t_goods;
SELECT '结束' AS `步骤`, NOW(0) AS `时间`;
