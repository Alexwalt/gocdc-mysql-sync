-- =============================================================================
--  cdc-sync 迁移测试造数：建库建表 + 造 200 万行数据
-- =============================================================================
--  库名    cdc_regression
--  数据量  t_user 20 万 + t_goods 40 万 + t_order 80 万 + t_appraisal 60 万 = 200 万
--          另有 3 张特殊场景小表：类型边界 / 联合主键 / 无主键（各 1 万行以内）
--  环境    MySQL 8.0 / 8.4 实测通过（MySQL 8.0 / 8.4 官方镜像）；用到 JSON 类型，
--          语法上 5.7 也能跑，但没有实测过
--  占用    数据 + 索引约 0.9 GB；ROW 格式 binlog 约 0.6 GB（实测）。源库磁盘预留 3 GB 以上，目标库同理
--  耗时    实测在 2 核 / 4G 的 MySQL 8.4 容器里约 80 秒（200 万行，每次提交都落盘）。
--          快慢主要取决于磁盘写入速度，和 buffer pool 大小关系不大
--          注意：客户端断开或被取消，MySQL 服务端仍会把当前这一批跑完。重跑之前先确认上一遍已经结束
--          （SHOW PROCESSLIST 里没有这个库的 INSERT），否则两个会话会互相等锁、抢着写同一批表
--
--  用法
--    mysql --default-character-set=utf8mb4 -h<源库地址> -u<账号> -p < 01-schema-and-mock-data.sql
--    或 Navicat / DBeaver / DataGrip 直接"运行 SQL 文件"（文件编码 UTF-8）
--
--  说明
--    1. 纯 SQL，不用存储过程，任何客户端都能跑；遇到第一个报错即停止
--    2. 会 DROP 并重建 cdc_regression 里的同名表，重复执行 = 清空重来
--    3. 每批 10 万行一个事务、自动提交。中途失败不用从头来：
--       在同一个会话里，从失败那一段的 SET @k 行开始接着跑即可
--    4. 数据由行号做整数哈希生成：可复现（重跑结果一致），不用 RAND()，
--       binlog_format 是 STATEMENT 也不会主备不一致；所有时间都不晚于脚本开始执行的那一刻
--    5. 完整流程见 ../README.md。最短路径：跑完本脚本 → 全量 dump 到目标库
--       → 从 dump 位点启动 cdc-sync → 两边各跑 03-verify.sql 核对基线
--       → cdcctl pause、目标库跑 04-target-insert-conflict.sql、cdcctl resume
--       → 源库跑 05-source-incremental-load.sql → 04b-source-touch.sql → 02-incremental-dml.sql
--       → 目标库跑 07-see-target.sql，看埋下的数据有没有被覆盖
-- =============================================================================

-- ---------------------------------------------------------------------------
-- 0. 会话设置 + 字典
-- ---------------------------------------------------------------------------
SET NAMES utf8mb4;
SET SESSION time_zone = '+08:00';          -- 固定北京时间，不受服务器时区影响
SET SESSION autocommit = 1;                -- 客户端若是手动提交模式，200 万行会变成一个大事务，这里强制改回自动提交
SET SESSION group_concat_max_len = 1048576;

SET @now   := NOW(0);                    -- 所有生成的时间都不晚于这一刻，避免出现"未来"的时间
SET @today := CURDATE();

-- 字典用空格分隔，可以自行增删；条数自动统计，第 3 节开头会打印出来
-- @province 和 @city 是一一对应的，两行必须同步改
SET @surname  := '赵 钱 孙 李 周 吴 郑 王 冯 陈 褚 卫 蒋 沈 韩 杨 朱 秦 尤 许 何 吕 施 张 孔 曹 严 华 金 魏 陶 姜';
SET @given    := '伟 芳 娜 敏 静 丽 强 磊 军 洋 勇 艳 杰 娟 涛 明 超 秀 霞 平 刚 桂 英 华 玉 萍 红 梅 兰 楠 欣 婷 浩 睿 晨 阳 怡 婕 琪 文 轩';
SET @province := '广东省 北京市 上海市 浙江省 江苏省 四川省 湖北省 湖南省 陕西省 山东省 福建省 天津市 重庆市 河南省 安徽省 云南省 辽宁省 河北省 江西省 广西壮族自治区 贵州省 山西省 黑龙江省 吉林省 福建省 江苏省 广东省 浙江省 山东省 四川省';
SET @city     := '广州市 北京市 上海市 杭州市 南京市 成都市 武汉市 长沙市 西安市 青岛市 厦门市 天津市 重庆市 郑州市 合肥市 昆明市 大连市 石家庄市 南昌市 南宁市 贵阳市 太原市 哈尔滨市 长春市 泉州市 苏州市 深圳市 宁波市 济南市 绵阳市';
SET @brand    := 'LV CHANEL GUCCI HERMES DIOR PRADA CELINE FENDI LOEWE BALENCIAGA BOTTEGA YSL COACH MK TORYBURCH BURBERRY MONCLER ROLEX OMEGA CARTIER TIFFANY VANCLEEF BVLGARI LONGCHAMP FERRAGAMO MCM GOYARD';
SET @category := '手提包 单肩包 双肩包 斜挎包 钱包 卡包 腰带 丝巾 围巾 腕表 手镯 项链 耳环 戒指 胸针 墨镜 鞋靴 帽子 服装 配饰';
SET @tag      := '高净值 价格敏感 新客 老客 收藏家 高频 复购 沉睡';
SET @desc     := '九成新，边角有轻微磨损。 附件齐全，含防尘袋和盒子。 五金有正常使用痕迹，无瑕疵。 经典老花款式，成色很好。 专柜在售款，支持验货。 稀缺配色，市场上比较少见。 尺码合适，日常通勤可背。 保存完好，几乎无使用痕迹。 有轻微划痕，不影响使用。 可提供购买凭证。';
SET @concl    := '经鉴定为正品。 鉴定结论为仿品。 结论存疑，建议复检。 皮质纹理符合品牌工艺特征。 五金件做工与序列号吻合。 缝线工艺存在明显差异。 内标印刷字体与正品不符。 附件齐全，含防尘袋与身份卡。 整体成色良好，边角有轻微磨损。 建议送品牌专柜二次核实。';
SET @n_surname  := LENGTH(@surname) - LENGTH(REPLACE(@surname, ' ', '')) + 1;
SET @n_given    := LENGTH(@given) - LENGTH(REPLACE(@given, ' ', '')) + 1;
SET @n_province := LENGTH(@province) - LENGTH(REPLACE(@province, ' ', '')) + 1;
SET @n_city     := LENGTH(@city) - LENGTH(REPLACE(@city, ' ', '')) + 1;
SET @n_brand    := LENGTH(@brand) - LENGTH(REPLACE(@brand, ' ', '')) + 1;
SET @n_category := LENGTH(@category) - LENGTH(REPLACE(@category, ' ', '')) + 1;
SET @n_tag      := LENGTH(@tag) - LENGTH(REPLACE(@tag, ' ', '')) + 1;
SET @n_desc     := LENGTH(@desc) - LENGTH(REPLACE(@desc, ' ', '')) + 1;
SET @n_concl    := LENGTH(@concl) - LENGTH(REPLACE(@concl, ' ', '')) + 1;

-- ---------------------------------------------------------------------------
-- 1. 建库建表
-- ---------------------------------------------------------------------------
CREATE DATABASE IF NOT EXISTS cdc_regression DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci;
USE cdc_regression;

DROP TABLE IF EXISTS t_user, t_goods, t_order, t_appraisal,
  t_type_coverage, t_user_favorite, t_app_feedback, _seq, _digit;

-- 1.1 用户表：100 万行。唯一键 ×2、JSON、可空时间列
--     TINYINT(1) 是业务库最常见的布尔写法，JDBC 驱动默认把它当布尔类型，迁移时容易被建成 BIT/BOOLEAN，值得测
CREATE TABLE t_user (
  id            BIGINT UNSIGNED NOT NULL AUTO_INCREMENT COMMENT '主键',
  user_no       VARCHAR(32)     NOT NULL COMMENT '用户编号',
  nickname      VARCHAR(64)     NOT NULL COMMENT '昵称',
  real_name     VARCHAR(64)              DEFAULT NULL COMMENT '真实姓名（约 10% 为 NULL）',
  phone         VARCHAR(20)     NOT NULL COMMENT '手机号',
  gender        TINYINT         NOT NULL DEFAULT 0 COMMENT '性别 0未知 1男 2女',
  province      VARCHAR(32)              DEFAULT NULL COMMENT '省',
  city          VARCHAR(32)              DEFAULT NULL COMMENT '市',
  level         TINYINT UNSIGNED NOT NULL DEFAULT 1 COMMENT '会员等级 1~6',
  status        TINYINT         NOT NULL DEFAULT 1 COMMENT '状态 1正常 2冻结 3注销',
  total_amount  DECIMAL(14,2)   NOT NULL DEFAULT 0.00 COMMENT '累计消费金额',
  tags          JSON                     DEFAULT NULL COMMENT '用户标签',
  last_login_at DATETIME                 DEFAULT NULL COMMENT '最后登录时间',
  remark        VARCHAR(255)             DEFAULT NULL COMMENT '备注',
  is_deleted    TINYINT(1)      NOT NULL DEFAULT 0 COMMENT '逻辑删除',
  created_at    DATETIME        NOT NULL COMMENT '注册时间',
  updated_at    DATETIME        NOT NULL COMMENT '更新时间',
  PRIMARY KEY (id),
  UNIQUE KEY uk_user_no (user_no),
  UNIQUE KEY uk_phone (phone),
  KEY idx_created_at (created_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_general_ci COMMENT='用户表';

-- 1.2 商品表：200 万行。TEXT + JSON 大字段、联合索引
CREATE TABLE t_goods (
  id              BIGINT UNSIGNED NOT NULL AUTO_INCREMENT COMMENT '主键',
  goods_no        VARCHAR(32)     NOT NULL COMMENT '商品编号',
  goods_name      VARCHAR(128)    NOT NULL COMMENT '商品名称',
  brand_id        INT UNSIGNED    NOT NULL COMMENT '品牌ID',
  category_id     INT UNSIGNED    NOT NULL COMMENT '类目ID',
  price           DECIMAL(12,2)   NOT NULL DEFAULT 0.00 COMMENT '售价',
  original_price  DECIMAL(12,2)   NOT NULL DEFAULT 0.00 COMMENT '专柜价',
  condition_level TINYINT         NOT NULL DEFAULT 1 COMMENT '成色 1全新 299新 395新 490新 5瑕疵',
  status          TINYINT         NOT NULL DEFAULT 1 COMMENT '状态 1在售 2已售 3下架 4待审核',
  cover_img       VARCHAR(255)    NOT NULL COMMENT '主图URL',
  images          JSON                     DEFAULT NULL COMMENT '图集',
  description     TEXT                     DEFAULT NULL COMMENT '商品描述',
  source          TINYINT         NOT NULL DEFAULT 1 COMMENT '来源 1寄售 2回收 3自营',
  seller_user_id  BIGINT UNSIGNED NOT NULL COMMENT '卖家用户ID',
  weight_gram     INT UNSIGNED             DEFAULT NULL COMMENT '重量(克)',
  is_deleted      TINYINT(1)      NOT NULL DEFAULT 0 COMMENT '逻辑删除',
  created_at      DATETIME        NOT NULL COMMENT '上架时间',
  updated_at      DATETIME(3)     NOT NULL COMMENT '更新时间（毫秒精度）',
  PRIMARY KEY (id),
  UNIQUE KEY uk_goods_no (goods_no),
  KEY idx_brand_category (brand_id, category_id),
  KEY idx_seller (seller_user_id),
  KEY idx_created_at (created_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_general_ci COMMENT='商品表';

-- 1.3 订单表：400 万行，最大的一张表。主键故意不连续（每 4 个跳 1 个），模拟删过数据的主键空洞
CREATE TABLE t_order (
  id                 BIGINT UNSIGNED NOT NULL AUTO_INCREMENT COMMENT '主键（故意留空洞）',
  order_no           VARCHAR(32)     NOT NULL COMMENT '订单号',
  user_id            BIGINT UNSIGNED NOT NULL COMMENT '买家用户ID',
  goods_id           BIGINT UNSIGNED NOT NULL COMMENT '商品ID',
  order_status       TINYINT         NOT NULL COMMENT '订单状态 1待付款 2待发货 3待收货 4已完成 5已取消 6退款中 7已退款',
  pay_status         TINYINT         NOT NULL COMMENT '支付状态 0未支付 1已支付 2已退款',
  pay_type           TINYINT                  DEFAULT NULL COMMENT '支付方式 1微信 2支付宝 3银联',
  goods_price        DECIMAL(12,2)   NOT NULL COMMENT '商品成交价',
  discount_amount    DECIMAL(12,2)   NOT NULL DEFAULT 0.00 COMMENT '优惠金额',
  pay_amount         DECIMAL(12,2)   NOT NULL COMMENT '实付金额',
  receiver_name      VARCHAR(64)     NOT NULL COMMENT '收货人',
  receiver_phone     VARCHAR(20)     NOT NULL COMMENT '收货电话',
  receiver_province  VARCHAR(32)     NOT NULL COMMENT '收货省',
  receiver_city      VARCHAR(32)     NOT NULL COMMENT '收货市',
  receiver_address   VARCHAR(255)    NOT NULL COMMENT '收货详细地址',
  buyer_remark       VARCHAR(255)             DEFAULT NULL COMMENT '买家备注',
  pay_time           DATETIME(3)              DEFAULT NULL COMMENT '支付时间',
  ship_time          DATETIME(3)              DEFAULT NULL COMMENT '发货时间',
  finish_time        DATETIME(3)              DEFAULT NULL COMMENT '完成时间',
  cancel_reason      VARCHAR(128)             DEFAULT NULL COMMENT '取消原因',
  is_deleted         TINYINT(1)      NOT NULL DEFAULT 0 COMMENT '逻辑删除',
  created_at         DATETIME        NOT NULL COMMENT '下单时间',
  updated_at         DATETIME(3)     NOT NULL COMMENT '更新时间（毫秒精度）',
  PRIMARY KEY (id),
  UNIQUE KEY uk_order_no (order_no),
  KEY idx_user (user_id, created_at),
  KEY idx_goods (goods_id),
  KEY idx_created_at (created_at),
  KEY idx_status_created (order_status, created_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_general_ci COMMENT='订单表';

-- 1.4 鉴定单表：300 万行。可空唯一键（CHAR 定长）、VARCHAR(1000)
CREATE TABLE t_appraisal (
  id               BIGINT UNSIGNED NOT NULL AUTO_INCREMENT COMMENT '主键',
  appraisal_no     VARCHAR(32)     NOT NULL COMMENT '鉴定单号',
  order_id         BIGINT UNSIGNED NOT NULL COMMENT '关联订单ID（对应 t_order.id）',
  goods_id         BIGINT UNSIGNED NOT NULL COMMENT '商品ID',
  user_id          BIGINT UNSIGNED NOT NULL COMMENT '送检用户ID',
  appraisal_status TINYINT         NOT NULL COMMENT '鉴定状态 1待收货 2鉴定中 3已出结论 4退回',
  appraisal_result TINYINT                  DEFAULT NULL COMMENT '鉴定结论 1正品 2仿品 3存疑',
  appraiser_id     INT UNSIGNED             DEFAULT NULL COMMENT '鉴定师ID',
  appraisal_fee    DECIMAL(10,2)   NOT NULL DEFAULT 0.00 COMMENT '鉴定费',
  report_no        VARCHAR(64)              DEFAULT NULL COMMENT '报告编号',
  barcode          CHAR(16)                 DEFAULT NULL COMMENT '防伪码（可空唯一键，约 20% 为 NULL）',
  images           JSON                     DEFAULT NULL COMMENT '鉴定图片',
  conclusion       VARCHAR(1000)            DEFAULT NULL COMMENT '鉴定结论（长文本）',
  finished_at      DATETIME(3)              DEFAULT NULL COMMENT '出结论时间',
  created_at       DATETIME        NOT NULL COMMENT '创建时间',
  updated_at       DATETIME(3)     NOT NULL COMMENT '更新时间（毫秒精度）',
  PRIMARY KEY (id),
  UNIQUE KEY uk_appraisal_no (appraisal_no),
  UNIQUE KEY uk_barcode (barcode),
  KEY idx_order (order_id),
  KEY idx_goods (goods_id),
  KEY idx_created_at (created_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_general_ci COMMENT='鉴定单表';

-- ---------------------------------------------------------------------------
-- 特殊场景表（数据量很小，专门用来试迁移工具对"边角情况"的处理；不需要可以整表不勾选）
-- ---------------------------------------------------------------------------

-- 1.5 类型边界表：MySQL 常用类型各一列，每行专门压一种边界值
CREATE TABLE t_type_coverage (
  id            INT UNSIGNED NOT NULL AUTO_INCREMENT COMMENT '主键',
  case_name     VARCHAR(64)  NOT NULL COMMENT '用例说明',
  -- 整数
  c_tinyint     TINYINT,   c_tinyint_u  TINYINT UNSIGNED,
  c_smallint    SMALLINT,  c_smallint_u SMALLINT UNSIGNED,
  c_mediumint   MEDIUMINT, c_mediumint_u MEDIUMINT UNSIGNED,
  c_int         INT,       c_int_u      INT UNSIGNED,
  c_bigint      BIGINT,    c_bigint_u   BIGINT UNSIGNED,
  -- 小数
  c_float       FLOAT, c_double DOUBLE, c_decimal DECIMAL(20,6), c_money DECIMAL(12,2),
  c_bit1        BIT(1), c_bit8 BIT(8),
  -- 字符串 / 文本
  c_char        CHAR(10), c_varchar VARCHAR(255),
  c_tinytext    TINYTEXT, c_text TEXT, c_mediumtext MEDIUMTEXT,
  -- 二进制
  c_binary      BINARY(16), c_varbinary VARBINARY(255), c_blob BLOB,
  -- 日期时间（TIMESTAMP 显式写 NULL DEFAULT NULL，避免 5.7 给第一列偷偷加上自动更新）
  c_date        DATE, c_time TIME(3), c_year YEAR,
  c_datetime    DATETIME, c_datetime3 DATETIME(3), c_datetime6 DATETIME(6),
  c_timestamp   TIMESTAMP NULL DEFAULT NULL, c_timestamp3 TIMESTAMP(3) NULL DEFAULT NULL,
  -- 其他
  c_enum        ENUM('pending','paid','shipped','done','cancelled'),
  c_set         SET('red','green','blue','yellow'),
  c_json        JSON,
  PRIMARY KEY (id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_general_ci COMMENT='类型边界覆盖表';

-- 1.6 联合主键表：无自增列 + utf8（mb3）字符集 + TIMESTAMP 自动更新
CREATE TABLE t_user_favorite (
  user_id     BIGINT UNSIGNED NOT NULL COMMENT '用户ID（联合主键 1）',
  goods_id    BIGINT UNSIGNED NOT NULL COMMENT '商品ID（联合主键 2）',
  fav_type    TINYINT         NOT NULL DEFAULT 1 COMMENT '收藏类型 1想买 2已买 3关注',
  remark      VARCHAR(255)             DEFAULT NULL COMMENT '备注',
  created_at  DATETIME        NOT NULL COMMENT '收藏时间',
  updated_at  TIMESTAMP       NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '更新时间',
  PRIMARY KEY (user_id, goods_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8 COLLATE=utf8_general_ci COMMENT='收藏表：联合主键 + utf8 字符集';

-- 1.7 无主键表：没有任何主键和唯一键，且故意含有 200 行完全重复的数据
CREATE TABLE t_app_feedback (
  user_id     BIGINT UNSIGNED NOT NULL COMMENT '用户ID',
  content     VARCHAR(500)    NOT NULL COMMENT '反馈内容',
  client_ver  VARCHAR(20)     NOT NULL COMMENT '客户端版本',
  created_at  DATETIME        NOT NULL COMMENT '提交时间'
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_general_ci COMMENT='意见反馈表：无主键 + 重复行';

-- ---------------------------------------------------------------------------
-- 2. 辅助表（造完数据会删掉）：_digit 0~9，_seq 0~99999
--    一次 CROSS JOIN 得到 10 万 × 10 = 100 万行，就是一批
-- ---------------------------------------------------------------------------
CREATE TABLE _digit (n TINYINT UNSIGNED NOT NULL PRIMARY KEY) ENGINE=InnoDB;
INSERT INTO _digit VALUES (0), (1), (2), (3), (4), (5), (6), (7), (8), (9);

CREATE TABLE _seq (n INT UNSIGNED NOT NULL PRIMARY KEY) ENGINE=InnoDB;
INSERT INTO _seq (n)
SELECT a.n + b.n * 10 + c.n * 100 + d.n * 1000 + e.n * 10000
FROM _digit a CROSS JOIN _digit b CROSS JOIN _digit c CROSS JOIN _digit d CROSS JOIN _digit e;

-- ---------------------------------------------------------------------------
-- 3. 业务表造数
--    读法：rn 是行号；r1~r8 是由行号算出的 0~9999 伪随机数（8 路互相独立）；最外层是最终列值
--    取字典第 n 个词：SUBSTRING_INDEX(SUBSTRING_INDEX(@字典, ' ', n), ' ', -1)
--    取一路随机数的某几位：r DIV 100 = 高两位，r DIV 10 % 10 = 十位，r % 10 = 个位
--    分配原则：金额、时间这类连续值用整路（r 本身）；状态、开关这类分类值用某几位，
--              且同一个字段只用一路，避免出现"已完成的订单全是高价"这种假相关
--    所有时间都不晚于脚本开始执行的那一刻
-- ---------------------------------------------------------------------------
SELECT @n_surname AS `姓氏数`, @n_given AS `名字数`, @n_province AS `省份数`, @n_city AS `城市数`,
       @n_brand AS `品牌数`, @n_category AS `类目数`, @n_tag AS `标签数`, @n_desc AS `描述短语数`, @n_concl AS `结论短语数`;

-- 3.1 t_user：20 万行，2 批
-- t_user：第 1/2 批
SET @k := 0;
INSERT INTO t_user (id, user_no, nickname, real_name, phone, gender, province, city, level, status,
                    total_amount, tags, last_login_at, remark, is_deleted, created_at, updated_at)
SELECT
  rn,
  CONCAT('U', LPAD(rn, 10, '0')),
  CONCAT(ELT(1 + r3 % 6, '', '', '', '小', '阿', '老'), SUBSTRING_INDEX(SUBSTRING_INDEX(@surname, ' ', 1 + r1 % @n_surname), ' ', -1), SUBSTRING_INDEX(SUBSTRING_INDEX(@given, ' ', 1 + r5 % @n_given), ' ', -1),
         ELT(1 + r4 % 7, '', '', '', '', '酱', '同学', '先生')),
  IF(r6 DIV 100 % 10 = 0, NULL, CONCAT(SUBSTRING_INDEX(SUBSTRING_INDEX(@surname, ' ', 1 + r1 % @n_surname), ' ', -1), SUBSTRING_INDEX(SUBSTRING_INDEX(@given, ' ', 1 + r8 % @n_given), ' ', -1), IF(r4 % 10 < 6, SUBSTRING_INDEX(SUBSTRING_INDEX(@given, ' ', 1 + r7 % @n_given), ' ', -1), ''))),
  CONCAT('1', ELT(1 + r2 % 7, '3', '5', '6', '7', '8', '9', '4'), LPAD((rn * 7919) % 1000000000, 9, '0')),
  IF(r6 % 10 = 0, 0, 1 + (r6 DIV 10) % 2),
  SUBSTRING_INDEX(SUBSTRING_INDEX(@province, ' ', pc), ' ', -1),
  SUBSTRING_INDEX(SUBSTRING_INDEX(@city, ' ', pc), ' ', -1),
  CASE WHEN r1 < 6000 THEN 1 WHEN r1 < 8500 THEN 2 WHEN r1 < 9500 THEN 3 WHEN r1 < 9900 THEN 4 WHEN r1 < 9990 THEN 5 ELSE 6 END,
  CASE WHEN r5 < 9000 THEN 1 WHEN r5 < 9800 THEN 2 ELSE 3 END,
  IF(r4 DIV 10 % 10 < 2, 0.00, ROUND(r8 * r8 / 200, 2)),
  IF(r3 DIV 10 % 100 < 30, NULL, JSON_ARRAY(SUBSTRING_INDEX(SUBSTRING_INDEX(@tag, ' ', 1 + r6 % @n_tag), ' ', -1), SUBSTRING_INDEX(SUBSTRING_INDEX(@tag, ' ', 1 + r8 % @n_tag), ' ', -1))),
  IF(r7 DIV 10 % 100 < 3, NULL,
     LEAST(DATE_ADD(@today, INTERVAL csec + (r1 % 120) * 86400 + r6 % 86400 SECOND), CAST(@now AS DATETIME))),
  IF(r7 DIV 100 < 5, CONCAT('来源：', ELT(1 + r5 % 5, '门店', '小程序', 'App', '转介绍', '广告投放')), NULL),
  IF(r5 DIV 10 % 100 < 3, 1, 0),
  LEAST(DATE_ADD(@today, INTERVAL csec SECOND), CAST(@now AS DATETIME)),
  LEAST(DATE_ADD(@today, INTERVAL csec + (r4 % 30) * 86400 + r6 % 86400 SECOND), CAST(@now AS DATETIME))
FROM (
  SELECT rn, r1, r2, r3, r4, r5, r6, r7, r8,
         1 + FLOOR(@n_province * POW(r2 / 10000, 1.5)) AS pc,                  -- 省市下标：排在前面的省市占比更高
         (r1 % 14 + 8) * 3600 + (r6 % 100) * 36 - (r8 * r8 * 1095 DIV 100000000) * 86400 AS csec   -- 注册时间：近 3 年，越近越多
  FROM (
    SELECT rn,
           (rn * 2654435761 MOD 4294967296) DIV 429497 AS r1,   -- r1~r8：由行号算出的 0~9999 伪随机数，8 路互相独立
           (rn * 2246822507 MOD 4294967296) DIV 429497 AS r2,
           (rn * 3266489909 MOD 4294967296) DIV 429497 AS r3,
           (rn * 668265263 MOD 4294967296) DIV 429497 AS r4,
           (rn * 2166136261 MOD 4294967296) DIV 429497 AS r5,
           (rn * 1540483477 MOD 4294967296) DIV 429497 AS r6,
           (rn * 4283543509 MOD 4294967296) DIV 429497 AS r7,
           (rn * 3301882366 MOD 4294967296) DIV 429497 AS r8
    FROM (
      SELECT CAST(@k * 100000 + s.n + 1 AS SIGNED) AS rn   -- 行号 = 第 @k 批的第 1~10 万行
      FROM _seq s
    ) x
  ) y
) z;

SELECT 't_user' AS `表`, @k + 1 AS `批次`, ROW_COUNT() AS `行数`, NOW(0) AS `时间`;

-- t_user：第 2/2 批
SET @k := 1;
INSERT INTO t_user (id, user_no, nickname, real_name, phone, gender, province, city, level, status,
                    total_amount, tags, last_login_at, remark, is_deleted, created_at, updated_at)
SELECT
  rn,
  CONCAT('U', LPAD(rn, 10, '0')),
  CONCAT(ELT(1 + r3 % 6, '', '', '', '小', '阿', '老'), SUBSTRING_INDEX(SUBSTRING_INDEX(@surname, ' ', 1 + r1 % @n_surname), ' ', -1), SUBSTRING_INDEX(SUBSTRING_INDEX(@given, ' ', 1 + r5 % @n_given), ' ', -1),
         ELT(1 + r4 % 7, '', '', '', '', '酱', '同学', '先生')),
  IF(r6 DIV 100 % 10 = 0, NULL, CONCAT(SUBSTRING_INDEX(SUBSTRING_INDEX(@surname, ' ', 1 + r1 % @n_surname), ' ', -1), SUBSTRING_INDEX(SUBSTRING_INDEX(@given, ' ', 1 + r8 % @n_given), ' ', -1), IF(r4 % 10 < 6, SUBSTRING_INDEX(SUBSTRING_INDEX(@given, ' ', 1 + r7 % @n_given), ' ', -1), ''))),
  CONCAT('1', ELT(1 + r2 % 7, '3', '5', '6', '7', '8', '9', '4'), LPAD((rn * 7919) % 1000000000, 9, '0')),
  IF(r6 % 10 = 0, 0, 1 + (r6 DIV 10) % 2),
  SUBSTRING_INDEX(SUBSTRING_INDEX(@province, ' ', pc), ' ', -1),
  SUBSTRING_INDEX(SUBSTRING_INDEX(@city, ' ', pc), ' ', -1),
  CASE WHEN r1 < 6000 THEN 1 WHEN r1 < 8500 THEN 2 WHEN r1 < 9500 THEN 3 WHEN r1 < 9900 THEN 4 WHEN r1 < 9990 THEN 5 ELSE 6 END,
  CASE WHEN r5 < 9000 THEN 1 WHEN r5 < 9800 THEN 2 ELSE 3 END,
  IF(r4 DIV 10 % 10 < 2, 0.00, ROUND(r8 * r8 / 200, 2)),
  IF(r3 DIV 10 % 100 < 30, NULL, JSON_ARRAY(SUBSTRING_INDEX(SUBSTRING_INDEX(@tag, ' ', 1 + r6 % @n_tag), ' ', -1), SUBSTRING_INDEX(SUBSTRING_INDEX(@tag, ' ', 1 + r8 % @n_tag), ' ', -1))),
  IF(r7 DIV 10 % 100 < 3, NULL,
     LEAST(DATE_ADD(@today, INTERVAL csec + (r1 % 120) * 86400 + r6 % 86400 SECOND), CAST(@now AS DATETIME))),
  IF(r7 DIV 100 < 5, CONCAT('来源：', ELT(1 + r5 % 5, '门店', '小程序', 'App', '转介绍', '广告投放')), NULL),
  IF(r5 DIV 10 % 100 < 3, 1, 0),
  LEAST(DATE_ADD(@today, INTERVAL csec SECOND), CAST(@now AS DATETIME)),
  LEAST(DATE_ADD(@today, INTERVAL csec + (r4 % 30) * 86400 + r6 % 86400 SECOND), CAST(@now AS DATETIME))
FROM (
  SELECT rn, r1, r2, r3, r4, r5, r6, r7, r8,
         1 + FLOOR(@n_province * POW(r2 / 10000, 1.5)) AS pc,                  -- 省市下标：排在前面的省市占比更高
         (r1 % 14 + 8) * 3600 + (r6 % 100) * 36 - (r8 * r8 * 1095 DIV 100000000) * 86400 AS csec   -- 注册时间：近 3 年，越近越多
  FROM (
    SELECT rn,
           (rn * 2654435761 MOD 4294967296) DIV 429497 AS r1,   -- r1~r8：由行号算出的 0~9999 伪随机数，8 路互相独立
           (rn * 2246822507 MOD 4294967296) DIV 429497 AS r2,
           (rn * 3266489909 MOD 4294967296) DIV 429497 AS r3,
           (rn * 668265263 MOD 4294967296) DIV 429497 AS r4,
           (rn * 2166136261 MOD 4294967296) DIV 429497 AS r5,
           (rn * 1540483477 MOD 4294967296) DIV 429497 AS r6,
           (rn * 4283543509 MOD 4294967296) DIV 429497 AS r7,
           (rn * 3301882366 MOD 4294967296) DIV 429497 AS r8
    FROM (
      SELECT CAST(@k * 100000 + s.n + 1 AS SIGNED) AS rn   -- 行号 = 第 @k 批的第 1~10 万行
      FROM _seq s
    ) x
  ) y
) z;

SELECT 't_user' AS `表`, @k + 1 AS `批次`, ROW_COUNT() AS `行数`, NOW(0) AS `时间`;

-- 3.2 t_goods：40 万行，4 批

-- t_goods：第 1/4 批
SET @k := 0;
INSERT INTO t_goods (id, goods_no, goods_name, brand_id, category_id, price, original_price, condition_level,
                     status, cover_img, images, description, source, seller_user_id, weight_gram, is_deleted, created_at, updated_at)
SELECT
  rn,
  CONCAT('G', LPAD(rn, 10, '0')),
  CONCAT(SUBSTRING_INDEX(SUBSTRING_INDEX(@brand, ' ', brand_no), ' ', -1), ' ',
         ELT(1 + r4 % 4, '经典款 ', '限量款 ', '复古 ', ''),
         SUBSTRING_INDEX(SUBSTRING_INDEX(@category, ' ', cat_no), ' ', -1),
         ELT(1 + r4 DIV 10 % 6, ' 95新', ' 99新', ' 全新', '', '', '')),
  brand_no,
  cat_no,
  ROUND(price, 2),
  ROUND(price * (1.1 + (r6 DIV 10 % 90) / 100), 2),
  CASE WHEN r4 DIV 100 < 5 THEN 1 WHEN r4 DIV 100 < 45 THEN 2 WHEN r4 DIV 100 < 90 THEN 3 WHEN r4 DIV 100 < 99 THEN 4 ELSE 5 END,
  CASE WHEN r6 DIV 100 < 55 THEN 1 WHEN r6 DIV 100 < 75 THEN 2 WHEN r6 DIV 100 < 90 THEN 3 ELSE 4 END,
  CONCAT('https://img.example.com/goods/', rn % 1000, '/', rn, '.jpg'),
  IF(r1 DIV 10 % 100 < 5, NULL,
     JSON_ARRAY(CONCAT('https://img.example.com/goods/', rn % 1000, '/', rn, '_1.jpg'),
                CONCAT('https://img.example.com/goods/', rn % 1000, '/', rn, '_2.jpg'),
                CONCAT('https://img.example.com/goods/', rn % 1000, '/', rn, '_3.jpg'))),
  IF(r6 % 10 = 0, NULL, CONCAT(SUBSTRING_INDEX(SUBSTRING_INDEX(@desc, ' ', 1 + r3 % 10), ' ', -1), SUBSTRING_INDEX(SUBSTRING_INDEX(@desc, ' ', 1 + r5 DIV 10 % 10), ' ', -1), SUBSTRING_INDEX(SUBSTRING_INDEX(@desc, ' ', 1 + r7 % 10), ' ', -1))),
  1 + r5 DIV 100 % 3,
  1 + r8 * (r3 DIV 100) + r1 % 10,                                   -- 卖家：少数用户挂了大量商品
  IF(r3 % 20 = 0, NULL, 50 + r7 DIV 10 * 3),
  IF(r8 DIV 10 % 100 < 3, 1, 0),
  LEAST(DATE_ADD(@today, INTERVAL csec SECOND), CAST(@now AS DATETIME)),
  LEAST(DATE_ADD(@today, INTERVAL csec * 1000000 + ((r8 % 720) * 3600 + r5 % 3600) * 1000000 + r1 % 1000 MICROSECOND), CAST(@now AS DATETIME))
FROM (
  SELECT rn, r1, r2, r3, r4, r5, r6, r7, r8,
         1 + FLOOR(@n_brand * POW(r1 / 10000, 1.5)) AS brand_no,             -- 品牌下标：头部品牌占比更高
         1 + r2 % @n_category                       AS cat_no,
         199 + r3 * r3 / 333                        AS price,              -- 售价 199 ~ 30 万，低价居多
         (r5 % 14 + 8) * 3600 + (r6 % 100) * 36 - (r7 * r7 * 1095 DIV 100000000) * 86400 AS csec   -- 上架时间：近 3 年，越近越多
  FROM (
    SELECT rn,
           (rn * 2654435761 MOD 4294967296) DIV 429497 AS r1,   -- r1~r8：由行号算出的 0~9999 伪随机数，8 路互相独立
           (rn * 2246822507 MOD 4294967296) DIV 429497 AS r2,
           (rn * 3266489909 MOD 4294967296) DIV 429497 AS r3,
           (rn * 668265263 MOD 4294967296) DIV 429497 AS r4,
           (rn * 2166136261 MOD 4294967296) DIV 429497 AS r5,
           (rn * 1540483477 MOD 4294967296) DIV 429497 AS r6,
           (rn * 4283543509 MOD 4294967296) DIV 429497 AS r7,
           (rn * 3301882366 MOD 4294967296) DIV 429497 AS r8
    FROM (
      SELECT CAST(@k * 100000 + s.n + 1 AS SIGNED) AS rn   -- 行号 = 第 @k 批的第 1~10 万行
      FROM _seq s
    ) x
  ) y
) z;

SELECT 't_goods' AS `表`, @k + 1 AS `批次`, ROW_COUNT() AS `行数`, NOW(0) AS `时间`;

-- t_goods：第 2/4 批
SET @k := 1;
INSERT INTO t_goods (id, goods_no, goods_name, brand_id, category_id, price, original_price, condition_level,
                     status, cover_img, images, description, source, seller_user_id, weight_gram, is_deleted, created_at, updated_at)
SELECT
  rn,
  CONCAT('G', LPAD(rn, 10, '0')),
  CONCAT(SUBSTRING_INDEX(SUBSTRING_INDEX(@brand, ' ', brand_no), ' ', -1), ' ',
         ELT(1 + r4 % 4, '经典款 ', '限量款 ', '复古 ', ''),
         SUBSTRING_INDEX(SUBSTRING_INDEX(@category, ' ', cat_no), ' ', -1),
         ELT(1 + r4 DIV 10 % 6, ' 95新', ' 99新', ' 全新', '', '', '')),
  brand_no,
  cat_no,
  ROUND(price, 2),
  ROUND(price * (1.1 + (r6 DIV 10 % 90) / 100), 2),
  CASE WHEN r4 DIV 100 < 5 THEN 1 WHEN r4 DIV 100 < 45 THEN 2 WHEN r4 DIV 100 < 90 THEN 3 WHEN r4 DIV 100 < 99 THEN 4 ELSE 5 END,
  CASE WHEN r6 DIV 100 < 55 THEN 1 WHEN r6 DIV 100 < 75 THEN 2 WHEN r6 DIV 100 < 90 THEN 3 ELSE 4 END,
  CONCAT('https://img.example.com/goods/', rn % 1000, '/', rn, '.jpg'),
  IF(r1 DIV 10 % 100 < 5, NULL,
     JSON_ARRAY(CONCAT('https://img.example.com/goods/', rn % 1000, '/', rn, '_1.jpg'),
                CONCAT('https://img.example.com/goods/', rn % 1000, '/', rn, '_2.jpg'),
                CONCAT('https://img.example.com/goods/', rn % 1000, '/', rn, '_3.jpg'))),
  IF(r6 % 10 = 0, NULL, CONCAT(SUBSTRING_INDEX(SUBSTRING_INDEX(@desc, ' ', 1 + r3 % 10), ' ', -1), SUBSTRING_INDEX(SUBSTRING_INDEX(@desc, ' ', 1 + r5 DIV 10 % 10), ' ', -1), SUBSTRING_INDEX(SUBSTRING_INDEX(@desc, ' ', 1 + r7 % 10), ' ', -1))),
  1 + r5 DIV 100 % 3,
  1 + r8 * (r3 DIV 100) + r1 % 10,                                   -- 卖家：少数用户挂了大量商品
  IF(r3 % 20 = 0, NULL, 50 + r7 DIV 10 * 3),
  IF(r8 DIV 10 % 100 < 3, 1, 0),
  LEAST(DATE_ADD(@today, INTERVAL csec SECOND), CAST(@now AS DATETIME)),
  LEAST(DATE_ADD(@today, INTERVAL csec * 1000000 + ((r8 % 720) * 3600 + r5 % 3600) * 1000000 + r1 % 1000 MICROSECOND), CAST(@now AS DATETIME))
FROM (
  SELECT rn, r1, r2, r3, r4, r5, r6, r7, r8,
         1 + FLOOR(@n_brand * POW(r1 / 10000, 1.5)) AS brand_no,             -- 品牌下标：头部品牌占比更高
         1 + r2 % @n_category                       AS cat_no,
         199 + r3 * r3 / 333                        AS price,              -- 售价 199 ~ 30 万，低价居多
         (r5 % 14 + 8) * 3600 + (r6 % 100) * 36 - (r7 * r7 * 1095 DIV 100000000) * 86400 AS csec   -- 上架时间：近 3 年，越近越多
  FROM (
    SELECT rn,
           (rn * 2654435761 MOD 4294967296) DIV 429497 AS r1,   -- r1~r8：由行号算出的 0~9999 伪随机数，8 路互相独立
           (rn * 2246822507 MOD 4294967296) DIV 429497 AS r2,
           (rn * 3266489909 MOD 4294967296) DIV 429497 AS r3,
           (rn * 668265263 MOD 4294967296) DIV 429497 AS r4,
           (rn * 2166136261 MOD 4294967296) DIV 429497 AS r5,
           (rn * 1540483477 MOD 4294967296) DIV 429497 AS r6,
           (rn * 4283543509 MOD 4294967296) DIV 429497 AS r7,
           (rn * 3301882366 MOD 4294967296) DIV 429497 AS r8
    FROM (
      SELECT CAST(@k * 100000 + s.n + 1 AS SIGNED) AS rn   -- 行号 = 第 @k 批的第 1~10 万行
      FROM _seq s
    ) x
  ) y
) z;

SELECT 't_goods' AS `表`, @k + 1 AS `批次`, ROW_COUNT() AS `行数`, NOW(0) AS `时间`;

-- t_goods：第 3/4 批
SET @k := 2;
INSERT INTO t_goods (id, goods_no, goods_name, brand_id, category_id, price, original_price, condition_level,
                     status, cover_img, images, description, source, seller_user_id, weight_gram, is_deleted, created_at, updated_at)
SELECT
  rn,
  CONCAT('G', LPAD(rn, 10, '0')),
  CONCAT(SUBSTRING_INDEX(SUBSTRING_INDEX(@brand, ' ', brand_no), ' ', -1), ' ',
         ELT(1 + r4 % 4, '经典款 ', '限量款 ', '复古 ', ''),
         SUBSTRING_INDEX(SUBSTRING_INDEX(@category, ' ', cat_no), ' ', -1),
         ELT(1 + r4 DIV 10 % 6, ' 95新', ' 99新', ' 全新', '', '', '')),
  brand_no,
  cat_no,
  ROUND(price, 2),
  ROUND(price * (1.1 + (r6 DIV 10 % 90) / 100), 2),
  CASE WHEN r4 DIV 100 < 5 THEN 1 WHEN r4 DIV 100 < 45 THEN 2 WHEN r4 DIV 100 < 90 THEN 3 WHEN r4 DIV 100 < 99 THEN 4 ELSE 5 END,
  CASE WHEN r6 DIV 100 < 55 THEN 1 WHEN r6 DIV 100 < 75 THEN 2 WHEN r6 DIV 100 < 90 THEN 3 ELSE 4 END,
  CONCAT('https://img.example.com/goods/', rn % 1000, '/', rn, '.jpg'),
  IF(r1 DIV 10 % 100 < 5, NULL,
     JSON_ARRAY(CONCAT('https://img.example.com/goods/', rn % 1000, '/', rn, '_1.jpg'),
                CONCAT('https://img.example.com/goods/', rn % 1000, '/', rn, '_2.jpg'),
                CONCAT('https://img.example.com/goods/', rn % 1000, '/', rn, '_3.jpg'))),
  IF(r6 % 10 = 0, NULL, CONCAT(SUBSTRING_INDEX(SUBSTRING_INDEX(@desc, ' ', 1 + r3 % 10), ' ', -1), SUBSTRING_INDEX(SUBSTRING_INDEX(@desc, ' ', 1 + r5 DIV 10 % 10), ' ', -1), SUBSTRING_INDEX(SUBSTRING_INDEX(@desc, ' ', 1 + r7 % 10), ' ', -1))),
  1 + r5 DIV 100 % 3,
  1 + r8 * (r3 DIV 100) + r1 % 10,                                   -- 卖家：少数用户挂了大量商品
  IF(r3 % 20 = 0, NULL, 50 + r7 DIV 10 * 3),
  IF(r8 DIV 10 % 100 < 3, 1, 0),
  LEAST(DATE_ADD(@today, INTERVAL csec SECOND), CAST(@now AS DATETIME)),
  LEAST(DATE_ADD(@today, INTERVAL csec * 1000000 + ((r8 % 720) * 3600 + r5 % 3600) * 1000000 + r1 % 1000 MICROSECOND), CAST(@now AS DATETIME))
FROM (
  SELECT rn, r1, r2, r3, r4, r5, r6, r7, r8,
         1 + FLOOR(@n_brand * POW(r1 / 10000, 1.5)) AS brand_no,             -- 品牌下标：头部品牌占比更高
         1 + r2 % @n_category                       AS cat_no,
         199 + r3 * r3 / 333                        AS price,              -- 售价 199 ~ 30 万，低价居多
         (r5 % 14 + 8) * 3600 + (r6 % 100) * 36 - (r7 * r7 * 1095 DIV 100000000) * 86400 AS csec   -- 上架时间：近 3 年，越近越多
  FROM (
    SELECT rn,
           (rn * 2654435761 MOD 4294967296) DIV 429497 AS r1,   -- r1~r8：由行号算出的 0~9999 伪随机数，8 路互相独立
           (rn * 2246822507 MOD 4294967296) DIV 429497 AS r2,
           (rn * 3266489909 MOD 4294967296) DIV 429497 AS r3,
           (rn * 668265263 MOD 4294967296) DIV 429497 AS r4,
           (rn * 2166136261 MOD 4294967296) DIV 429497 AS r5,
           (rn * 1540483477 MOD 4294967296) DIV 429497 AS r6,
           (rn * 4283543509 MOD 4294967296) DIV 429497 AS r7,
           (rn * 3301882366 MOD 4294967296) DIV 429497 AS r8
    FROM (
      SELECT CAST(@k * 100000 + s.n + 1 AS SIGNED) AS rn   -- 行号 = 第 @k 批的第 1~10 万行
      FROM _seq s
    ) x
  ) y
) z;

SELECT 't_goods' AS `表`, @k + 1 AS `批次`, ROW_COUNT() AS `行数`, NOW(0) AS `时间`;

-- t_goods：第 4/4 批
SET @k := 3;
INSERT INTO t_goods (id, goods_no, goods_name, brand_id, category_id, price, original_price, condition_level,
                     status, cover_img, images, description, source, seller_user_id, weight_gram, is_deleted, created_at, updated_at)
SELECT
  rn,
  CONCAT('G', LPAD(rn, 10, '0')),
  CONCAT(SUBSTRING_INDEX(SUBSTRING_INDEX(@brand, ' ', brand_no), ' ', -1), ' ',
         ELT(1 + r4 % 4, '经典款 ', '限量款 ', '复古 ', ''),
         SUBSTRING_INDEX(SUBSTRING_INDEX(@category, ' ', cat_no), ' ', -1),
         ELT(1 + r4 DIV 10 % 6, ' 95新', ' 99新', ' 全新', '', '', '')),
  brand_no,
  cat_no,
  ROUND(price, 2),
  ROUND(price * (1.1 + (r6 DIV 10 % 90) / 100), 2),
  CASE WHEN r4 DIV 100 < 5 THEN 1 WHEN r4 DIV 100 < 45 THEN 2 WHEN r4 DIV 100 < 90 THEN 3 WHEN r4 DIV 100 < 99 THEN 4 ELSE 5 END,
  CASE WHEN r6 DIV 100 < 55 THEN 1 WHEN r6 DIV 100 < 75 THEN 2 WHEN r6 DIV 100 < 90 THEN 3 ELSE 4 END,
  CONCAT('https://img.example.com/goods/', rn % 1000, '/', rn, '.jpg'),
  IF(r1 DIV 10 % 100 < 5, NULL,
     JSON_ARRAY(CONCAT('https://img.example.com/goods/', rn % 1000, '/', rn, '_1.jpg'),
                CONCAT('https://img.example.com/goods/', rn % 1000, '/', rn, '_2.jpg'),
                CONCAT('https://img.example.com/goods/', rn % 1000, '/', rn, '_3.jpg'))),
  IF(r6 % 10 = 0, NULL, CONCAT(SUBSTRING_INDEX(SUBSTRING_INDEX(@desc, ' ', 1 + r3 % 10), ' ', -1), SUBSTRING_INDEX(SUBSTRING_INDEX(@desc, ' ', 1 + r5 DIV 10 % 10), ' ', -1), SUBSTRING_INDEX(SUBSTRING_INDEX(@desc, ' ', 1 + r7 % 10), ' ', -1))),
  1 + r5 DIV 100 % 3,
  1 + r8 * (r3 DIV 100) + r1 % 10,                                   -- 卖家：少数用户挂了大量商品
  IF(r3 % 20 = 0, NULL, 50 + r7 DIV 10 * 3),
  IF(r8 DIV 10 % 100 < 3, 1, 0),
  LEAST(DATE_ADD(@today, INTERVAL csec SECOND), CAST(@now AS DATETIME)),
  LEAST(DATE_ADD(@today, INTERVAL csec * 1000000 + ((r8 % 720) * 3600 + r5 % 3600) * 1000000 + r1 % 1000 MICROSECOND), CAST(@now AS DATETIME))
FROM (
  SELECT rn, r1, r2, r3, r4, r5, r6, r7, r8,
         1 + FLOOR(@n_brand * POW(r1 / 10000, 1.5)) AS brand_no,             -- 品牌下标：头部品牌占比更高
         1 + r2 % @n_category                       AS cat_no,
         199 + r3 * r3 / 333                        AS price,              -- 售价 199 ~ 30 万，低价居多
         (r5 % 14 + 8) * 3600 + (r6 % 100) * 36 - (r7 * r7 * 1095 DIV 100000000) * 86400 AS csec   -- 上架时间：近 3 年，越近越多
  FROM (
    SELECT rn,
           (rn * 2654435761 MOD 4294967296) DIV 429497 AS r1,   -- r1~r8：由行号算出的 0~9999 伪随机数，8 路互相独立
           (rn * 2246822507 MOD 4294967296) DIV 429497 AS r2,
           (rn * 3266489909 MOD 4294967296) DIV 429497 AS r3,
           (rn * 668265263 MOD 4294967296) DIV 429497 AS r4,
           (rn * 2166136261 MOD 4294967296) DIV 429497 AS r5,
           (rn * 1540483477 MOD 4294967296) DIV 429497 AS r6,
           (rn * 4283543509 MOD 4294967296) DIV 429497 AS r7,
           (rn * 3301882366 MOD 4294967296) DIV 429497 AS r8
    FROM (
      SELECT CAST(@k * 100000 + s.n + 1 AS SIGNED) AS rn   -- 行号 = 第 @k 批的第 1~10 万行
      FROM _seq s
    ) x
  ) y
) z;

SELECT 't_goods' AS `表`, @k + 1 AS `批次`, ROW_COUNT() AS `行数`, NOW(0) AS `时间`;

-- 3.3 t_order：80 万行，8 批（最大的一张表）

-- t_order：第 1/8 批
SET @k := 0;
INSERT INTO t_order (id, order_no, user_id, goods_id, order_status, pay_status, pay_type, goods_price,
                     discount_amount, pay_amount, receiver_name, receiver_phone, receiver_province, receiver_city,
                     receiver_address, buyer_remark, pay_time, ship_time, finish_time, cancel_reason, is_deleted,
                     created_at, updated_at)
SELECT
  id,
  CONCAT('O', LPAD(id, 11, '0')),
  1 + r4 * (r6 DIV 100) + r8 % 10,                                             -- 买家：少数用户订单特别多
  1 + (r5 * 2) * (r7 DIV 100) + r3 DIV 10 % 20,                               -- 商品：少数商品订单特别多
  st,
  CASE WHEN st = 7 THEN 2 WHEN st IN (2, 3, 4, 6) THEN 1 ELSE 0 END,
  IF(st IN (2, 3, 4, 6, 7), 1 + r2 % 3, NULL),
  ROUND(price, 2),
  discount,
  ROUND(price, 2) - discount,
  CONCAT(SUBSTRING_INDEX(SUBSTRING_INDEX(@surname, ' ', 1 + r6 % @n_surname), ' ', -1), SUBSTRING_INDEX(SUBSTRING_INDEX(@given, ' ', 1 + r7 % @n_given), ' ', -1)),
  CONCAT('1', ELT(1 + r5 % 7, '3', '5', '6', '7', '8', '9', '4'), LPAD((rn * 104729) % 1000000000, 9, '0')),
  SUBSTRING_INDEX(SUBSTRING_INDEX(@province, ' ', pc), ' ', -1),
  SUBSTRING_INDEX(SUBSTRING_INDEX(@city, ' ', pc), ' ', -1),
  CONCAT(SUBSTRING_INDEX(SUBSTRING_INDEX(@province, ' ', pc), ' ', -1), SUBSTRING_INDEX(SUBSTRING_INDEX(@city, ' ', pc), ' ', -1),
         ELT(1 + r1 DIV 10 % 12, '城东区', '城西区', '城北区', '高新区', '经开区', '新城区',
                       '中心区', '滨江区', '大学城', '商务区', '老城区', '文创区'),
         ELT(1 + r3 % 10, '人民路', '建设路', '解放路', '中山路', '和平路', '幸福路', '朝阳路', '光明路', '文化路', '科技路'),
         r8 DIV 10 + 1, '号',
         ELT(1 + r3 DIV 100 % 6, '小区', '公寓', '花园', '大厦', '广场', '中心'),
         r1 % 30 + 1, '栋', r8 DIV 10 % 30 + 1, '单元', r3 DIV 10 + 1, '室'),
  IF(r4 % 10 < 7, NULL,
     ELT(1 + r4 DIV 10 % 9, '尽快发货，谢谢', '包装请仔细一点', '发顺丰', '可以周末送吗',
                             '放到驿站就行', '不要放门口', '电话联系我', '周末不在家', '自提')),
  IF(st IN (2, 3, 4, 6, 7), LEAST(DATE_ADD(@today, INTERVAL csec * 1000000 + (r2 DIV 10) * 180000 MICROSECOND), CAST(@now AS DATETIME)), NULL),     -- 下单后 30 分钟内
  IF(st IN (3, 4, 6, 7), LEAST(DATE_ADD(@today, INTERVAL csec * 1000000 + 180000000 + (r5 DIV 10 % 10) * 17000000000 MICROSECOND), CAST(@now AS DATETIME)), NULL),    -- 下单后 30 分钟 ~ 48 小时
  IF(st = 4, LEAST(DATE_ADD(@today, INTERVAL csec * 1000000 + 154000000000 + (r3 DIV 10 % 240 + 1) * 3600000000 MICROSECOND), CAST(@now AS DATETIME)), NULL),                 -- 下单后 43 小时 ~ 11 天
  IF(st = 5, ELT(1 + r7 DIV 10 % 5, '不想要了', '拍错了', '地址填错', '价格波动', '与卖家协商一致'), NULL),
  IF(st = 5 AND r6 DIV 100 % 5 < 2, 1, 0),
  LEAST(DATE_ADD(@today, INTERVAL csec SECOND), CAST(@now AS DATETIME)),
  LEAST(DATE_ADD(@today, INTERVAL csec * 1000000 + upd_d MICROSECOND), CAST(@now AS DATETIME))
FROM (
  SELECT rn, r1, r2, r3, r4, r5, r6, r7, r8,
         rn + rn DIV 4                           AS id,     -- 主键每 4 个跳 1 个：400 万行，最大 id 500 万
         CASE WHEN r1 DIV 100 < 5 THEN 1 WHEN r1 DIV 100 < 15 THEN 2 WHEN r1 DIV 100 < 25 THEN 3
              WHEN r1 DIV 100 < 87 THEN 4 WHEN r1 DIV 100 < 97 THEN 5 WHEN r1 DIV 100 < 98 THEN 6 ELSE 7 END AS st,   -- 5/10/10/62/10/1/2 %
         1 + FLOOR(@n_province * POW(r2 / 10000, 1.5)) AS pc,
         199 + r3 * r3 / 333                     AS price,
         IF(r6 % 100 < 15, ROUND((199 + r3 * r3 / 333) * (r7 % 15 + 1) / 100, 2), 0) AS discount,   -- 15% 的订单有 1%~15% 优惠
         (r5 DIV 100 % 14 + 8) * 3600 + (r6 % 100) * 36 - (r8 * r8 * 1095 DIV 100000000) * 86400 AS csec,           -- 下单时间：近 3 年，越近越多
         CASE WHEN r1 DIV 100 >= 25 AND r1 DIV 100 < 87 THEN 154000000000 + (r3 DIV 10 % 240 + 1) * 3600000000      -- 更新时间 = 最后一次状态变化， 再加 1 小时内的零头
              WHEN r1 DIV 100 >= 15 THEN 180000000 + (r5 DIV 10 % 10) * 17000000000
              WHEN r1 DIV 100 < 5 THEN (r2 DIV 10) * 180000 ELSE 0 END + r8 % 3600000 AS upd_d
  FROM (
    SELECT rn,
           (rn * 2654435761 MOD 4294967296) DIV 429497 AS r1,   -- r1~r8：由行号算出的 0~9999 伪随机数，8 路互相独立
           (rn * 2246822507 MOD 4294967296) DIV 429497 AS r2,
           (rn * 3266489909 MOD 4294967296) DIV 429497 AS r3,
           (rn * 668265263 MOD 4294967296) DIV 429497 AS r4,
           (rn * 2166136261 MOD 4294967296) DIV 429497 AS r5,
           (rn * 1540483477 MOD 4294967296) DIV 429497 AS r6,
           (rn * 4283543509 MOD 4294967296) DIV 429497 AS r7,
           (rn * 3301882366 MOD 4294967296) DIV 429497 AS r8
    FROM (
      SELECT CAST(@k * 100000 + s.n + 1 AS SIGNED) AS rn   -- 行号 = 第 @k 批的第 1~10 万行
      FROM _seq s
    ) x
  ) y
) z;

SELECT 't_order' AS `表`, @k + 1 AS `批次`, ROW_COUNT() AS `行数`, NOW(0) AS `时间`;

-- t_order：第 2/8 批
SET @k := 1;
INSERT INTO t_order (id, order_no, user_id, goods_id, order_status, pay_status, pay_type, goods_price,
                     discount_amount, pay_amount, receiver_name, receiver_phone, receiver_province, receiver_city,
                     receiver_address, buyer_remark, pay_time, ship_time, finish_time, cancel_reason, is_deleted,
                     created_at, updated_at)
SELECT
  id,
  CONCAT('O', LPAD(id, 11, '0')),
  1 + r4 * (r6 DIV 100) + r8 % 10,                                             -- 买家：少数用户订单特别多
  1 + (r5 * 2) * (r7 DIV 100) + r3 DIV 10 % 20,                               -- 商品：少数商品订单特别多
  st,
  CASE WHEN st = 7 THEN 2 WHEN st IN (2, 3, 4, 6) THEN 1 ELSE 0 END,
  IF(st IN (2, 3, 4, 6, 7), 1 + r2 % 3, NULL),
  ROUND(price, 2),
  discount,
  ROUND(price, 2) - discount,
  CONCAT(SUBSTRING_INDEX(SUBSTRING_INDEX(@surname, ' ', 1 + r6 % @n_surname), ' ', -1), SUBSTRING_INDEX(SUBSTRING_INDEX(@given, ' ', 1 + r7 % @n_given), ' ', -1)),
  CONCAT('1', ELT(1 + r5 % 7, '3', '5', '6', '7', '8', '9', '4'), LPAD((rn * 104729) % 1000000000, 9, '0')),
  SUBSTRING_INDEX(SUBSTRING_INDEX(@province, ' ', pc), ' ', -1),
  SUBSTRING_INDEX(SUBSTRING_INDEX(@city, ' ', pc), ' ', -1),
  CONCAT(SUBSTRING_INDEX(SUBSTRING_INDEX(@province, ' ', pc), ' ', -1), SUBSTRING_INDEX(SUBSTRING_INDEX(@city, ' ', pc), ' ', -1),
         ELT(1 + r1 DIV 10 % 12, '城东区', '城西区', '城北区', '高新区', '经开区', '新城区',
                       '中心区', '滨江区', '大学城', '商务区', '老城区', '文创区'),
         ELT(1 + r3 % 10, '人民路', '建设路', '解放路', '中山路', '和平路', '幸福路', '朝阳路', '光明路', '文化路', '科技路'),
         r8 DIV 10 + 1, '号',
         ELT(1 + r3 DIV 100 % 6, '小区', '公寓', '花园', '大厦', '广场', '中心'),
         r1 % 30 + 1, '栋', r8 DIV 10 % 30 + 1, '单元', r3 DIV 10 + 1, '室'),
  IF(r4 % 10 < 7, NULL,
     ELT(1 + r4 DIV 10 % 9, '尽快发货，谢谢', '包装请仔细一点', '发顺丰', '可以周末送吗',
                             '放到驿站就行', '不要放门口', '电话联系我', '周末不在家', '自提')),
  IF(st IN (2, 3, 4, 6, 7), LEAST(DATE_ADD(@today, INTERVAL csec * 1000000 + (r2 DIV 10) * 180000 MICROSECOND), CAST(@now AS DATETIME)), NULL),     -- 下单后 30 分钟内
  IF(st IN (3, 4, 6, 7), LEAST(DATE_ADD(@today, INTERVAL csec * 1000000 + 180000000 + (r5 DIV 10 % 10) * 17000000000 MICROSECOND), CAST(@now AS DATETIME)), NULL),    -- 下单后 30 分钟 ~ 48 小时
  IF(st = 4, LEAST(DATE_ADD(@today, INTERVAL csec * 1000000 + 154000000000 + (r3 DIV 10 % 240 + 1) * 3600000000 MICROSECOND), CAST(@now AS DATETIME)), NULL),                 -- 下单后 43 小时 ~ 11 天
  IF(st = 5, ELT(1 + r7 DIV 10 % 5, '不想要了', '拍错了', '地址填错', '价格波动', '与卖家协商一致'), NULL),
  IF(st = 5 AND r6 DIV 100 % 5 < 2, 1, 0),
  LEAST(DATE_ADD(@today, INTERVAL csec SECOND), CAST(@now AS DATETIME)),
  LEAST(DATE_ADD(@today, INTERVAL csec * 1000000 + upd_d MICROSECOND), CAST(@now AS DATETIME))
FROM (
  SELECT rn, r1, r2, r3, r4, r5, r6, r7, r8,
         rn + rn DIV 4                           AS id,     -- 主键每 4 个跳 1 个：400 万行，最大 id 500 万
         CASE WHEN r1 DIV 100 < 5 THEN 1 WHEN r1 DIV 100 < 15 THEN 2 WHEN r1 DIV 100 < 25 THEN 3
              WHEN r1 DIV 100 < 87 THEN 4 WHEN r1 DIV 100 < 97 THEN 5 WHEN r1 DIV 100 < 98 THEN 6 ELSE 7 END AS st,   -- 5/10/10/62/10/1/2 %
         1 + FLOOR(@n_province * POW(r2 / 10000, 1.5)) AS pc,
         199 + r3 * r3 / 333                     AS price,
         IF(r6 % 100 < 15, ROUND((199 + r3 * r3 / 333) * (r7 % 15 + 1) / 100, 2), 0) AS discount,   -- 15% 的订单有 1%~15% 优惠
         (r5 DIV 100 % 14 + 8) * 3600 + (r6 % 100) * 36 - (r8 * r8 * 1095 DIV 100000000) * 86400 AS csec,           -- 下单时间：近 3 年，越近越多
         CASE WHEN r1 DIV 100 >= 25 AND r1 DIV 100 < 87 THEN 154000000000 + (r3 DIV 10 % 240 + 1) * 3600000000      -- 更新时间 = 最后一次状态变化， 再加 1 小时内的零头
              WHEN r1 DIV 100 >= 15 THEN 180000000 + (r5 DIV 10 % 10) * 17000000000
              WHEN r1 DIV 100 < 5 THEN (r2 DIV 10) * 180000 ELSE 0 END + r8 % 3600000 AS upd_d
  FROM (
    SELECT rn,
           (rn * 2654435761 MOD 4294967296) DIV 429497 AS r1,   -- r1~r8：由行号算出的 0~9999 伪随机数，8 路互相独立
           (rn * 2246822507 MOD 4294967296) DIV 429497 AS r2,
           (rn * 3266489909 MOD 4294967296) DIV 429497 AS r3,
           (rn * 668265263 MOD 4294967296) DIV 429497 AS r4,
           (rn * 2166136261 MOD 4294967296) DIV 429497 AS r5,
           (rn * 1540483477 MOD 4294967296) DIV 429497 AS r6,
           (rn * 4283543509 MOD 4294967296) DIV 429497 AS r7,
           (rn * 3301882366 MOD 4294967296) DIV 429497 AS r8
    FROM (
      SELECT CAST(@k * 100000 + s.n + 1 AS SIGNED) AS rn   -- 行号 = 第 @k 批的第 1~10 万行
      FROM _seq s
    ) x
  ) y
) z;

SELECT 't_order' AS `表`, @k + 1 AS `批次`, ROW_COUNT() AS `行数`, NOW(0) AS `时间`;

-- t_order：第 3/8 批
SET @k := 2;
INSERT INTO t_order (id, order_no, user_id, goods_id, order_status, pay_status, pay_type, goods_price,
                     discount_amount, pay_amount, receiver_name, receiver_phone, receiver_province, receiver_city,
                     receiver_address, buyer_remark, pay_time, ship_time, finish_time, cancel_reason, is_deleted,
                     created_at, updated_at)
SELECT
  id,
  CONCAT('O', LPAD(id, 11, '0')),
  1 + r4 * (r6 DIV 100) + r8 % 10,                                             -- 买家：少数用户订单特别多
  1 + (r5 * 2) * (r7 DIV 100) + r3 DIV 10 % 20,                               -- 商品：少数商品订单特别多
  st,
  CASE WHEN st = 7 THEN 2 WHEN st IN (2, 3, 4, 6) THEN 1 ELSE 0 END,
  IF(st IN (2, 3, 4, 6, 7), 1 + r2 % 3, NULL),
  ROUND(price, 2),
  discount,
  ROUND(price, 2) - discount,
  CONCAT(SUBSTRING_INDEX(SUBSTRING_INDEX(@surname, ' ', 1 + r6 % @n_surname), ' ', -1), SUBSTRING_INDEX(SUBSTRING_INDEX(@given, ' ', 1 + r7 % @n_given), ' ', -1)),
  CONCAT('1', ELT(1 + r5 % 7, '3', '5', '6', '7', '8', '9', '4'), LPAD((rn * 104729) % 1000000000, 9, '0')),
  SUBSTRING_INDEX(SUBSTRING_INDEX(@province, ' ', pc), ' ', -1),
  SUBSTRING_INDEX(SUBSTRING_INDEX(@city, ' ', pc), ' ', -1),
  CONCAT(SUBSTRING_INDEX(SUBSTRING_INDEX(@province, ' ', pc), ' ', -1), SUBSTRING_INDEX(SUBSTRING_INDEX(@city, ' ', pc), ' ', -1),
         ELT(1 + r1 DIV 10 % 12, '城东区', '城西区', '城北区', '高新区', '经开区', '新城区',
                       '中心区', '滨江区', '大学城', '商务区', '老城区', '文创区'),
         ELT(1 + r3 % 10, '人民路', '建设路', '解放路', '中山路', '和平路', '幸福路', '朝阳路', '光明路', '文化路', '科技路'),
         r8 DIV 10 + 1, '号',
         ELT(1 + r3 DIV 100 % 6, '小区', '公寓', '花园', '大厦', '广场', '中心'),
         r1 % 30 + 1, '栋', r8 DIV 10 % 30 + 1, '单元', r3 DIV 10 + 1, '室'),
  IF(r4 % 10 < 7, NULL,
     ELT(1 + r4 DIV 10 % 9, '尽快发货，谢谢', '包装请仔细一点', '发顺丰', '可以周末送吗',
                             '放到驿站就行', '不要放门口', '电话联系我', '周末不在家', '自提')),
  IF(st IN (2, 3, 4, 6, 7), LEAST(DATE_ADD(@today, INTERVAL csec * 1000000 + (r2 DIV 10) * 180000 MICROSECOND), CAST(@now AS DATETIME)), NULL),     -- 下单后 30 分钟内
  IF(st IN (3, 4, 6, 7), LEAST(DATE_ADD(@today, INTERVAL csec * 1000000 + 180000000 + (r5 DIV 10 % 10) * 17000000000 MICROSECOND), CAST(@now AS DATETIME)), NULL),    -- 下单后 30 分钟 ~ 48 小时
  IF(st = 4, LEAST(DATE_ADD(@today, INTERVAL csec * 1000000 + 154000000000 + (r3 DIV 10 % 240 + 1) * 3600000000 MICROSECOND), CAST(@now AS DATETIME)), NULL),                 -- 下单后 43 小时 ~ 11 天
  IF(st = 5, ELT(1 + r7 DIV 10 % 5, '不想要了', '拍错了', '地址填错', '价格波动', '与卖家协商一致'), NULL),
  IF(st = 5 AND r6 DIV 100 % 5 < 2, 1, 0),
  LEAST(DATE_ADD(@today, INTERVAL csec SECOND), CAST(@now AS DATETIME)),
  LEAST(DATE_ADD(@today, INTERVAL csec * 1000000 + upd_d MICROSECOND), CAST(@now AS DATETIME))
FROM (
  SELECT rn, r1, r2, r3, r4, r5, r6, r7, r8,
         rn + rn DIV 4                           AS id,     -- 主键每 4 个跳 1 个：400 万行，最大 id 500 万
         CASE WHEN r1 DIV 100 < 5 THEN 1 WHEN r1 DIV 100 < 15 THEN 2 WHEN r1 DIV 100 < 25 THEN 3
              WHEN r1 DIV 100 < 87 THEN 4 WHEN r1 DIV 100 < 97 THEN 5 WHEN r1 DIV 100 < 98 THEN 6 ELSE 7 END AS st,   -- 5/10/10/62/10/1/2 %
         1 + FLOOR(@n_province * POW(r2 / 10000, 1.5)) AS pc,
         199 + r3 * r3 / 333                     AS price,
         IF(r6 % 100 < 15, ROUND((199 + r3 * r3 / 333) * (r7 % 15 + 1) / 100, 2), 0) AS discount,   -- 15% 的订单有 1%~15% 优惠
         (r5 DIV 100 % 14 + 8) * 3600 + (r6 % 100) * 36 - (r8 * r8 * 1095 DIV 100000000) * 86400 AS csec,           -- 下单时间：近 3 年，越近越多
         CASE WHEN r1 DIV 100 >= 25 AND r1 DIV 100 < 87 THEN 154000000000 + (r3 DIV 10 % 240 + 1) * 3600000000      -- 更新时间 = 最后一次状态变化， 再加 1 小时内的零头
              WHEN r1 DIV 100 >= 15 THEN 180000000 + (r5 DIV 10 % 10) * 17000000000
              WHEN r1 DIV 100 < 5 THEN (r2 DIV 10) * 180000 ELSE 0 END + r8 % 3600000 AS upd_d
  FROM (
    SELECT rn,
           (rn * 2654435761 MOD 4294967296) DIV 429497 AS r1,   -- r1~r8：由行号算出的 0~9999 伪随机数，8 路互相独立
           (rn * 2246822507 MOD 4294967296) DIV 429497 AS r2,
           (rn * 3266489909 MOD 4294967296) DIV 429497 AS r3,
           (rn * 668265263 MOD 4294967296) DIV 429497 AS r4,
           (rn * 2166136261 MOD 4294967296) DIV 429497 AS r5,
           (rn * 1540483477 MOD 4294967296) DIV 429497 AS r6,
           (rn * 4283543509 MOD 4294967296) DIV 429497 AS r7,
           (rn * 3301882366 MOD 4294967296) DIV 429497 AS r8
    FROM (
      SELECT CAST(@k * 100000 + s.n + 1 AS SIGNED) AS rn   -- 行号 = 第 @k 批的第 1~10 万行
      FROM _seq s
    ) x
  ) y
) z;

SELECT 't_order' AS `表`, @k + 1 AS `批次`, ROW_COUNT() AS `行数`, NOW(0) AS `时间`;

-- t_order：第 4/8 批
SET @k := 3;
INSERT INTO t_order (id, order_no, user_id, goods_id, order_status, pay_status, pay_type, goods_price,
                     discount_amount, pay_amount, receiver_name, receiver_phone, receiver_province, receiver_city,
                     receiver_address, buyer_remark, pay_time, ship_time, finish_time, cancel_reason, is_deleted,
                     created_at, updated_at)
SELECT
  id,
  CONCAT('O', LPAD(id, 11, '0')),
  1 + r4 * (r6 DIV 100) + r8 % 10,                                             -- 买家：少数用户订单特别多
  1 + (r5 * 2) * (r7 DIV 100) + r3 DIV 10 % 20,                               -- 商品：少数商品订单特别多
  st,
  CASE WHEN st = 7 THEN 2 WHEN st IN (2, 3, 4, 6) THEN 1 ELSE 0 END,
  IF(st IN (2, 3, 4, 6, 7), 1 + r2 % 3, NULL),
  ROUND(price, 2),
  discount,
  ROUND(price, 2) - discount,
  CONCAT(SUBSTRING_INDEX(SUBSTRING_INDEX(@surname, ' ', 1 + r6 % @n_surname), ' ', -1), SUBSTRING_INDEX(SUBSTRING_INDEX(@given, ' ', 1 + r7 % @n_given), ' ', -1)),
  CONCAT('1', ELT(1 + r5 % 7, '3', '5', '6', '7', '8', '9', '4'), LPAD((rn * 104729) % 1000000000, 9, '0')),
  SUBSTRING_INDEX(SUBSTRING_INDEX(@province, ' ', pc), ' ', -1),
  SUBSTRING_INDEX(SUBSTRING_INDEX(@city, ' ', pc), ' ', -1),
  CONCAT(SUBSTRING_INDEX(SUBSTRING_INDEX(@province, ' ', pc), ' ', -1), SUBSTRING_INDEX(SUBSTRING_INDEX(@city, ' ', pc), ' ', -1),
         ELT(1 + r1 DIV 10 % 12, '城东区', '城西区', '城北区', '高新区', '经开区', '新城区',
                       '中心区', '滨江区', '大学城', '商务区', '老城区', '文创区'),
         ELT(1 + r3 % 10, '人民路', '建设路', '解放路', '中山路', '和平路', '幸福路', '朝阳路', '光明路', '文化路', '科技路'),
         r8 DIV 10 + 1, '号',
         ELT(1 + r3 DIV 100 % 6, '小区', '公寓', '花园', '大厦', '广场', '中心'),
         r1 % 30 + 1, '栋', r8 DIV 10 % 30 + 1, '单元', r3 DIV 10 + 1, '室'),
  IF(r4 % 10 < 7, NULL,
     ELT(1 + r4 DIV 10 % 9, '尽快发货，谢谢', '包装请仔细一点', '发顺丰', '可以周末送吗',
                             '放到驿站就行', '不要放门口', '电话联系我', '周末不在家', '自提')),
  IF(st IN (2, 3, 4, 6, 7), LEAST(DATE_ADD(@today, INTERVAL csec * 1000000 + (r2 DIV 10) * 180000 MICROSECOND), CAST(@now AS DATETIME)), NULL),     -- 下单后 30 分钟内
  IF(st IN (3, 4, 6, 7), LEAST(DATE_ADD(@today, INTERVAL csec * 1000000 + 180000000 + (r5 DIV 10 % 10) * 17000000000 MICROSECOND), CAST(@now AS DATETIME)), NULL),    -- 下单后 30 分钟 ~ 48 小时
  IF(st = 4, LEAST(DATE_ADD(@today, INTERVAL csec * 1000000 + 154000000000 + (r3 DIV 10 % 240 + 1) * 3600000000 MICROSECOND), CAST(@now AS DATETIME)), NULL),                 -- 下单后 43 小时 ~ 11 天
  IF(st = 5, ELT(1 + r7 DIV 10 % 5, '不想要了', '拍错了', '地址填错', '价格波动', '与卖家协商一致'), NULL),
  IF(st = 5 AND r6 DIV 100 % 5 < 2, 1, 0),
  LEAST(DATE_ADD(@today, INTERVAL csec SECOND), CAST(@now AS DATETIME)),
  LEAST(DATE_ADD(@today, INTERVAL csec * 1000000 + upd_d MICROSECOND), CAST(@now AS DATETIME))
FROM (
  SELECT rn, r1, r2, r3, r4, r5, r6, r7, r8,
         rn + rn DIV 4                           AS id,     -- 主键每 4 个跳 1 个：400 万行，最大 id 500 万
         CASE WHEN r1 DIV 100 < 5 THEN 1 WHEN r1 DIV 100 < 15 THEN 2 WHEN r1 DIV 100 < 25 THEN 3
              WHEN r1 DIV 100 < 87 THEN 4 WHEN r1 DIV 100 < 97 THEN 5 WHEN r1 DIV 100 < 98 THEN 6 ELSE 7 END AS st,   -- 5/10/10/62/10/1/2 %
         1 + FLOOR(@n_province * POW(r2 / 10000, 1.5)) AS pc,
         199 + r3 * r3 / 333                     AS price,
         IF(r6 % 100 < 15, ROUND((199 + r3 * r3 / 333) * (r7 % 15 + 1) / 100, 2), 0) AS discount,   -- 15% 的订单有 1%~15% 优惠
         (r5 DIV 100 % 14 + 8) * 3600 + (r6 % 100) * 36 - (r8 * r8 * 1095 DIV 100000000) * 86400 AS csec,           -- 下单时间：近 3 年，越近越多
         CASE WHEN r1 DIV 100 >= 25 AND r1 DIV 100 < 87 THEN 154000000000 + (r3 DIV 10 % 240 + 1) * 3600000000      -- 更新时间 = 最后一次状态变化， 再加 1 小时内的零头
              WHEN r1 DIV 100 >= 15 THEN 180000000 + (r5 DIV 10 % 10) * 17000000000
              WHEN r1 DIV 100 < 5 THEN (r2 DIV 10) * 180000 ELSE 0 END + r8 % 3600000 AS upd_d
  FROM (
    SELECT rn,
           (rn * 2654435761 MOD 4294967296) DIV 429497 AS r1,   -- r1~r8：由行号算出的 0~9999 伪随机数，8 路互相独立
           (rn * 2246822507 MOD 4294967296) DIV 429497 AS r2,
           (rn * 3266489909 MOD 4294967296) DIV 429497 AS r3,
           (rn * 668265263 MOD 4294967296) DIV 429497 AS r4,
           (rn * 2166136261 MOD 4294967296) DIV 429497 AS r5,
           (rn * 1540483477 MOD 4294967296) DIV 429497 AS r6,
           (rn * 4283543509 MOD 4294967296) DIV 429497 AS r7,
           (rn * 3301882366 MOD 4294967296) DIV 429497 AS r8
    FROM (
      SELECT CAST(@k * 100000 + s.n + 1 AS SIGNED) AS rn   -- 行号 = 第 @k 批的第 1~10 万行
      FROM _seq s
    ) x
  ) y
) z;

SELECT 't_order' AS `表`, @k + 1 AS `批次`, ROW_COUNT() AS `行数`, NOW(0) AS `时间`;

-- t_order：第 5/8 批
SET @k := 4;
INSERT INTO t_order (id, order_no, user_id, goods_id, order_status, pay_status, pay_type, goods_price,
                     discount_amount, pay_amount, receiver_name, receiver_phone, receiver_province, receiver_city,
                     receiver_address, buyer_remark, pay_time, ship_time, finish_time, cancel_reason, is_deleted,
                     created_at, updated_at)
SELECT
  id,
  CONCAT('O', LPAD(id, 11, '0')),
  1 + r4 * (r6 DIV 100) + r8 % 10,                                             -- 买家：少数用户订单特别多
  1 + (r5 * 2) * (r7 DIV 100) + r3 DIV 10 % 20,                               -- 商品：少数商品订单特别多
  st,
  CASE WHEN st = 7 THEN 2 WHEN st IN (2, 3, 4, 6) THEN 1 ELSE 0 END,
  IF(st IN (2, 3, 4, 6, 7), 1 + r2 % 3, NULL),
  ROUND(price, 2),
  discount,
  ROUND(price, 2) - discount,
  CONCAT(SUBSTRING_INDEX(SUBSTRING_INDEX(@surname, ' ', 1 + r6 % @n_surname), ' ', -1), SUBSTRING_INDEX(SUBSTRING_INDEX(@given, ' ', 1 + r7 % @n_given), ' ', -1)),
  CONCAT('1', ELT(1 + r5 % 7, '3', '5', '6', '7', '8', '9', '4'), LPAD((rn * 104729) % 1000000000, 9, '0')),
  SUBSTRING_INDEX(SUBSTRING_INDEX(@province, ' ', pc), ' ', -1),
  SUBSTRING_INDEX(SUBSTRING_INDEX(@city, ' ', pc), ' ', -1),
  CONCAT(SUBSTRING_INDEX(SUBSTRING_INDEX(@province, ' ', pc), ' ', -1), SUBSTRING_INDEX(SUBSTRING_INDEX(@city, ' ', pc), ' ', -1),
         ELT(1 + r1 DIV 10 % 12, '城东区', '城西区', '城北区', '高新区', '经开区', '新城区',
                       '中心区', '滨江区', '大学城', '商务区', '老城区', '文创区'),
         ELT(1 + r3 % 10, '人民路', '建设路', '解放路', '中山路', '和平路', '幸福路', '朝阳路', '光明路', '文化路', '科技路'),
         r8 DIV 10 + 1, '号',
         ELT(1 + r3 DIV 100 % 6, '小区', '公寓', '花园', '大厦', '广场', '中心'),
         r1 % 30 + 1, '栋', r8 DIV 10 % 30 + 1, '单元', r3 DIV 10 + 1, '室'),
  IF(r4 % 10 < 7, NULL,
     ELT(1 + r4 DIV 10 % 9, '尽快发货，谢谢', '包装请仔细一点', '发顺丰', '可以周末送吗',
                             '放到驿站就行', '不要放门口', '电话联系我', '周末不在家', '自提')),
  IF(st IN (2, 3, 4, 6, 7), LEAST(DATE_ADD(@today, INTERVAL csec * 1000000 + (r2 DIV 10) * 180000 MICROSECOND), CAST(@now AS DATETIME)), NULL),     -- 下单后 30 分钟内
  IF(st IN (3, 4, 6, 7), LEAST(DATE_ADD(@today, INTERVAL csec * 1000000 + 180000000 + (r5 DIV 10 % 10) * 17000000000 MICROSECOND), CAST(@now AS DATETIME)), NULL),    -- 下单后 30 分钟 ~ 48 小时
  IF(st = 4, LEAST(DATE_ADD(@today, INTERVAL csec * 1000000 + 154000000000 + (r3 DIV 10 % 240 + 1) * 3600000000 MICROSECOND), CAST(@now AS DATETIME)), NULL),                 -- 下单后 43 小时 ~ 11 天
  IF(st = 5, ELT(1 + r7 DIV 10 % 5, '不想要了', '拍错了', '地址填错', '价格波动', '与卖家协商一致'), NULL),
  IF(st = 5 AND r6 DIV 100 % 5 < 2, 1, 0),
  LEAST(DATE_ADD(@today, INTERVAL csec SECOND), CAST(@now AS DATETIME)),
  LEAST(DATE_ADD(@today, INTERVAL csec * 1000000 + upd_d MICROSECOND), CAST(@now AS DATETIME))
FROM (
  SELECT rn, r1, r2, r3, r4, r5, r6, r7, r8,
         rn + rn DIV 4                           AS id,     -- 主键每 4 个跳 1 个：400 万行，最大 id 500 万
         CASE WHEN r1 DIV 100 < 5 THEN 1 WHEN r1 DIV 100 < 15 THEN 2 WHEN r1 DIV 100 < 25 THEN 3
              WHEN r1 DIV 100 < 87 THEN 4 WHEN r1 DIV 100 < 97 THEN 5 WHEN r1 DIV 100 < 98 THEN 6 ELSE 7 END AS st,   -- 5/10/10/62/10/1/2 %
         1 + FLOOR(@n_province * POW(r2 / 10000, 1.5)) AS pc,
         199 + r3 * r3 / 333                     AS price,
         IF(r6 % 100 < 15, ROUND((199 + r3 * r3 / 333) * (r7 % 15 + 1) / 100, 2), 0) AS discount,   -- 15% 的订单有 1%~15% 优惠
         (r5 DIV 100 % 14 + 8) * 3600 + (r6 % 100) * 36 - (r8 * r8 * 1095 DIV 100000000) * 86400 AS csec,           -- 下单时间：近 3 年，越近越多
         CASE WHEN r1 DIV 100 >= 25 AND r1 DIV 100 < 87 THEN 154000000000 + (r3 DIV 10 % 240 + 1) * 3600000000      -- 更新时间 = 最后一次状态变化， 再加 1 小时内的零头
              WHEN r1 DIV 100 >= 15 THEN 180000000 + (r5 DIV 10 % 10) * 17000000000
              WHEN r1 DIV 100 < 5 THEN (r2 DIV 10) * 180000 ELSE 0 END + r8 % 3600000 AS upd_d
  FROM (
    SELECT rn,
           (rn * 2654435761 MOD 4294967296) DIV 429497 AS r1,   -- r1~r8：由行号算出的 0~9999 伪随机数，8 路互相独立
           (rn * 2246822507 MOD 4294967296) DIV 429497 AS r2,
           (rn * 3266489909 MOD 4294967296) DIV 429497 AS r3,
           (rn * 668265263 MOD 4294967296) DIV 429497 AS r4,
           (rn * 2166136261 MOD 4294967296) DIV 429497 AS r5,
           (rn * 1540483477 MOD 4294967296) DIV 429497 AS r6,
           (rn * 4283543509 MOD 4294967296) DIV 429497 AS r7,
           (rn * 3301882366 MOD 4294967296) DIV 429497 AS r8
    FROM (
      SELECT CAST(@k * 100000 + s.n + 1 AS SIGNED) AS rn   -- 行号 = 第 @k 批的第 1~10 万行
      FROM _seq s
    ) x
  ) y
) z;

SELECT 't_order' AS `表`, @k + 1 AS `批次`, ROW_COUNT() AS `行数`, NOW(0) AS `时间`;

-- t_order：第 6/8 批
SET @k := 5;
INSERT INTO t_order (id, order_no, user_id, goods_id, order_status, pay_status, pay_type, goods_price,
                     discount_amount, pay_amount, receiver_name, receiver_phone, receiver_province, receiver_city,
                     receiver_address, buyer_remark, pay_time, ship_time, finish_time, cancel_reason, is_deleted,
                     created_at, updated_at)
SELECT
  id,
  CONCAT('O', LPAD(id, 11, '0')),
  1 + r4 * (r6 DIV 100) + r8 % 10,                                             -- 买家：少数用户订单特别多
  1 + (r5 * 2) * (r7 DIV 100) + r3 DIV 10 % 20,                               -- 商品：少数商品订单特别多
  st,
  CASE WHEN st = 7 THEN 2 WHEN st IN (2, 3, 4, 6) THEN 1 ELSE 0 END,
  IF(st IN (2, 3, 4, 6, 7), 1 + r2 % 3, NULL),
  ROUND(price, 2),
  discount,
  ROUND(price, 2) - discount,
  CONCAT(SUBSTRING_INDEX(SUBSTRING_INDEX(@surname, ' ', 1 + r6 % @n_surname), ' ', -1), SUBSTRING_INDEX(SUBSTRING_INDEX(@given, ' ', 1 + r7 % @n_given), ' ', -1)),
  CONCAT('1', ELT(1 + r5 % 7, '3', '5', '6', '7', '8', '9', '4'), LPAD((rn * 104729) % 1000000000, 9, '0')),
  SUBSTRING_INDEX(SUBSTRING_INDEX(@province, ' ', pc), ' ', -1),
  SUBSTRING_INDEX(SUBSTRING_INDEX(@city, ' ', pc), ' ', -1),
  CONCAT(SUBSTRING_INDEX(SUBSTRING_INDEX(@province, ' ', pc), ' ', -1), SUBSTRING_INDEX(SUBSTRING_INDEX(@city, ' ', pc), ' ', -1),
         ELT(1 + r1 DIV 10 % 12, '城东区', '城西区', '城北区', '高新区', '经开区', '新城区',
                       '中心区', '滨江区', '大学城', '商务区', '老城区', '文创区'),
         ELT(1 + r3 % 10, '人民路', '建设路', '解放路', '中山路', '和平路', '幸福路', '朝阳路', '光明路', '文化路', '科技路'),
         r8 DIV 10 + 1, '号',
         ELT(1 + r3 DIV 100 % 6, '小区', '公寓', '花园', '大厦', '广场', '中心'),
         r1 % 30 + 1, '栋', r8 DIV 10 % 30 + 1, '单元', r3 DIV 10 + 1, '室'),
  IF(r4 % 10 < 7, NULL,
     ELT(1 + r4 DIV 10 % 9, '尽快发货，谢谢', '包装请仔细一点', '发顺丰', '可以周末送吗',
                             '放到驿站就行', '不要放门口', '电话联系我', '周末不在家', '自提')),
  IF(st IN (2, 3, 4, 6, 7), LEAST(DATE_ADD(@today, INTERVAL csec * 1000000 + (r2 DIV 10) * 180000 MICROSECOND), CAST(@now AS DATETIME)), NULL),     -- 下单后 30 分钟内
  IF(st IN (3, 4, 6, 7), LEAST(DATE_ADD(@today, INTERVAL csec * 1000000 + 180000000 + (r5 DIV 10 % 10) * 17000000000 MICROSECOND), CAST(@now AS DATETIME)), NULL),    -- 下单后 30 分钟 ~ 48 小时
  IF(st = 4, LEAST(DATE_ADD(@today, INTERVAL csec * 1000000 + 154000000000 + (r3 DIV 10 % 240 + 1) * 3600000000 MICROSECOND), CAST(@now AS DATETIME)), NULL),                 -- 下单后 43 小时 ~ 11 天
  IF(st = 5, ELT(1 + r7 DIV 10 % 5, '不想要了', '拍错了', '地址填错', '价格波动', '与卖家协商一致'), NULL),
  IF(st = 5 AND r6 DIV 100 % 5 < 2, 1, 0),
  LEAST(DATE_ADD(@today, INTERVAL csec SECOND), CAST(@now AS DATETIME)),
  LEAST(DATE_ADD(@today, INTERVAL csec * 1000000 + upd_d MICROSECOND), CAST(@now AS DATETIME))
FROM (
  SELECT rn, r1, r2, r3, r4, r5, r6, r7, r8,
         rn + rn DIV 4                           AS id,     -- 主键每 4 个跳 1 个：400 万行，最大 id 500 万
         CASE WHEN r1 DIV 100 < 5 THEN 1 WHEN r1 DIV 100 < 15 THEN 2 WHEN r1 DIV 100 < 25 THEN 3
              WHEN r1 DIV 100 < 87 THEN 4 WHEN r1 DIV 100 < 97 THEN 5 WHEN r1 DIV 100 < 98 THEN 6 ELSE 7 END AS st,   -- 5/10/10/62/10/1/2 %
         1 + FLOOR(@n_province * POW(r2 / 10000, 1.5)) AS pc,
         199 + r3 * r3 / 333                     AS price,
         IF(r6 % 100 < 15, ROUND((199 + r3 * r3 / 333) * (r7 % 15 + 1) / 100, 2), 0) AS discount,   -- 15% 的订单有 1%~15% 优惠
         (r5 DIV 100 % 14 + 8) * 3600 + (r6 % 100) * 36 - (r8 * r8 * 1095 DIV 100000000) * 86400 AS csec,           -- 下单时间：近 3 年，越近越多
         CASE WHEN r1 DIV 100 >= 25 AND r1 DIV 100 < 87 THEN 154000000000 + (r3 DIV 10 % 240 + 1) * 3600000000      -- 更新时间 = 最后一次状态变化， 再加 1 小时内的零头
              WHEN r1 DIV 100 >= 15 THEN 180000000 + (r5 DIV 10 % 10) * 17000000000
              WHEN r1 DIV 100 < 5 THEN (r2 DIV 10) * 180000 ELSE 0 END + r8 % 3600000 AS upd_d
  FROM (
    SELECT rn,
           (rn * 2654435761 MOD 4294967296) DIV 429497 AS r1,   -- r1~r8：由行号算出的 0~9999 伪随机数，8 路互相独立
           (rn * 2246822507 MOD 4294967296) DIV 429497 AS r2,
           (rn * 3266489909 MOD 4294967296) DIV 429497 AS r3,
           (rn * 668265263 MOD 4294967296) DIV 429497 AS r4,
           (rn * 2166136261 MOD 4294967296) DIV 429497 AS r5,
           (rn * 1540483477 MOD 4294967296) DIV 429497 AS r6,
           (rn * 4283543509 MOD 4294967296) DIV 429497 AS r7,
           (rn * 3301882366 MOD 4294967296) DIV 429497 AS r8
    FROM (
      SELECT CAST(@k * 100000 + s.n + 1 AS SIGNED) AS rn   -- 行号 = 第 @k 批的第 1~10 万行
      FROM _seq s
    ) x
  ) y
) z;

SELECT 't_order' AS `表`, @k + 1 AS `批次`, ROW_COUNT() AS `行数`, NOW(0) AS `时间`;

-- t_order：第 7/8 批
SET @k := 6;
INSERT INTO t_order (id, order_no, user_id, goods_id, order_status, pay_status, pay_type, goods_price,
                     discount_amount, pay_amount, receiver_name, receiver_phone, receiver_province, receiver_city,
                     receiver_address, buyer_remark, pay_time, ship_time, finish_time, cancel_reason, is_deleted,
                     created_at, updated_at)
SELECT
  id,
  CONCAT('O', LPAD(id, 11, '0')),
  1 + r4 * (r6 DIV 100) + r8 % 10,                                             -- 买家：少数用户订单特别多
  1 + (r5 * 2) * (r7 DIV 100) + r3 DIV 10 % 20,                               -- 商品：少数商品订单特别多
  st,
  CASE WHEN st = 7 THEN 2 WHEN st IN (2, 3, 4, 6) THEN 1 ELSE 0 END,
  IF(st IN (2, 3, 4, 6, 7), 1 + r2 % 3, NULL),
  ROUND(price, 2),
  discount,
  ROUND(price, 2) - discount,
  CONCAT(SUBSTRING_INDEX(SUBSTRING_INDEX(@surname, ' ', 1 + r6 % @n_surname), ' ', -1), SUBSTRING_INDEX(SUBSTRING_INDEX(@given, ' ', 1 + r7 % @n_given), ' ', -1)),
  CONCAT('1', ELT(1 + r5 % 7, '3', '5', '6', '7', '8', '9', '4'), LPAD((rn * 104729) % 1000000000, 9, '0')),
  SUBSTRING_INDEX(SUBSTRING_INDEX(@province, ' ', pc), ' ', -1),
  SUBSTRING_INDEX(SUBSTRING_INDEX(@city, ' ', pc), ' ', -1),
  CONCAT(SUBSTRING_INDEX(SUBSTRING_INDEX(@province, ' ', pc), ' ', -1), SUBSTRING_INDEX(SUBSTRING_INDEX(@city, ' ', pc), ' ', -1),
         ELT(1 + r1 DIV 10 % 12, '城东区', '城西区', '城北区', '高新区', '经开区', '新城区',
                       '中心区', '滨江区', '大学城', '商务区', '老城区', '文创区'),
         ELT(1 + r3 % 10, '人民路', '建设路', '解放路', '中山路', '和平路', '幸福路', '朝阳路', '光明路', '文化路', '科技路'),
         r8 DIV 10 + 1, '号',
         ELT(1 + r3 DIV 100 % 6, '小区', '公寓', '花园', '大厦', '广场', '中心'),
         r1 % 30 + 1, '栋', r8 DIV 10 % 30 + 1, '单元', r3 DIV 10 + 1, '室'),
  IF(r4 % 10 < 7, NULL,
     ELT(1 + r4 DIV 10 % 9, '尽快发货，谢谢', '包装请仔细一点', '发顺丰', '可以周末送吗',
                             '放到驿站就行', '不要放门口', '电话联系我', '周末不在家', '自提')),
  IF(st IN (2, 3, 4, 6, 7), LEAST(DATE_ADD(@today, INTERVAL csec * 1000000 + (r2 DIV 10) * 180000 MICROSECOND), CAST(@now AS DATETIME)), NULL),     -- 下单后 30 分钟内
  IF(st IN (3, 4, 6, 7), LEAST(DATE_ADD(@today, INTERVAL csec * 1000000 + 180000000 + (r5 DIV 10 % 10) * 17000000000 MICROSECOND), CAST(@now AS DATETIME)), NULL),    -- 下单后 30 分钟 ~ 48 小时
  IF(st = 4, LEAST(DATE_ADD(@today, INTERVAL csec * 1000000 + 154000000000 + (r3 DIV 10 % 240 + 1) * 3600000000 MICROSECOND), CAST(@now AS DATETIME)), NULL),                 -- 下单后 43 小时 ~ 11 天
  IF(st = 5, ELT(1 + r7 DIV 10 % 5, '不想要了', '拍错了', '地址填错', '价格波动', '与卖家协商一致'), NULL),
  IF(st = 5 AND r6 DIV 100 % 5 < 2, 1, 0),
  LEAST(DATE_ADD(@today, INTERVAL csec SECOND), CAST(@now AS DATETIME)),
  LEAST(DATE_ADD(@today, INTERVAL csec * 1000000 + upd_d MICROSECOND), CAST(@now AS DATETIME))
FROM (
  SELECT rn, r1, r2, r3, r4, r5, r6, r7, r8,
         rn + rn DIV 4                           AS id,     -- 主键每 4 个跳 1 个：400 万行，最大 id 500 万
         CASE WHEN r1 DIV 100 < 5 THEN 1 WHEN r1 DIV 100 < 15 THEN 2 WHEN r1 DIV 100 < 25 THEN 3
              WHEN r1 DIV 100 < 87 THEN 4 WHEN r1 DIV 100 < 97 THEN 5 WHEN r1 DIV 100 < 98 THEN 6 ELSE 7 END AS st,   -- 5/10/10/62/10/1/2 %
         1 + FLOOR(@n_province * POW(r2 / 10000, 1.5)) AS pc,
         199 + r3 * r3 / 333                     AS price,
         IF(r6 % 100 < 15, ROUND((199 + r3 * r3 / 333) * (r7 % 15 + 1) / 100, 2), 0) AS discount,   -- 15% 的订单有 1%~15% 优惠
         (r5 DIV 100 % 14 + 8) * 3600 + (r6 % 100) * 36 - (r8 * r8 * 1095 DIV 100000000) * 86400 AS csec,           -- 下单时间：近 3 年，越近越多
         CASE WHEN r1 DIV 100 >= 25 AND r1 DIV 100 < 87 THEN 154000000000 + (r3 DIV 10 % 240 + 1) * 3600000000      -- 更新时间 = 最后一次状态变化， 再加 1 小时内的零头
              WHEN r1 DIV 100 >= 15 THEN 180000000 + (r5 DIV 10 % 10) * 17000000000
              WHEN r1 DIV 100 < 5 THEN (r2 DIV 10) * 180000 ELSE 0 END + r8 % 3600000 AS upd_d
  FROM (
    SELECT rn,
           (rn * 2654435761 MOD 4294967296) DIV 429497 AS r1,   -- r1~r8：由行号算出的 0~9999 伪随机数，8 路互相独立
           (rn * 2246822507 MOD 4294967296) DIV 429497 AS r2,
           (rn * 3266489909 MOD 4294967296) DIV 429497 AS r3,
           (rn * 668265263 MOD 4294967296) DIV 429497 AS r4,
           (rn * 2166136261 MOD 4294967296) DIV 429497 AS r5,
           (rn * 1540483477 MOD 4294967296) DIV 429497 AS r6,
           (rn * 4283543509 MOD 4294967296) DIV 429497 AS r7,
           (rn * 3301882366 MOD 4294967296) DIV 429497 AS r8
    FROM (
      SELECT CAST(@k * 100000 + s.n + 1 AS SIGNED) AS rn   -- 行号 = 第 @k 批的第 1~10 万行
      FROM _seq s
    ) x
  ) y
) z;

SELECT 't_order' AS `表`, @k + 1 AS `批次`, ROW_COUNT() AS `行数`, NOW(0) AS `时间`;

-- t_order：第 8/8 批
SET @k := 7;
INSERT INTO t_order (id, order_no, user_id, goods_id, order_status, pay_status, pay_type, goods_price,
                     discount_amount, pay_amount, receiver_name, receiver_phone, receiver_province, receiver_city,
                     receiver_address, buyer_remark, pay_time, ship_time, finish_time, cancel_reason, is_deleted,
                     created_at, updated_at)
SELECT
  id,
  CONCAT('O', LPAD(id, 11, '0')),
  1 + r4 * (r6 DIV 100) + r8 % 10,                                             -- 买家：少数用户订单特别多
  1 + (r5 * 2) * (r7 DIV 100) + r3 DIV 10 % 20,                               -- 商品：少数商品订单特别多
  st,
  CASE WHEN st = 7 THEN 2 WHEN st IN (2, 3, 4, 6) THEN 1 ELSE 0 END,
  IF(st IN (2, 3, 4, 6, 7), 1 + r2 % 3, NULL),
  ROUND(price, 2),
  discount,
  ROUND(price, 2) - discount,
  CONCAT(SUBSTRING_INDEX(SUBSTRING_INDEX(@surname, ' ', 1 + r6 % @n_surname), ' ', -1), SUBSTRING_INDEX(SUBSTRING_INDEX(@given, ' ', 1 + r7 % @n_given), ' ', -1)),
  CONCAT('1', ELT(1 + r5 % 7, '3', '5', '6', '7', '8', '9', '4'), LPAD((rn * 104729) % 1000000000, 9, '0')),
  SUBSTRING_INDEX(SUBSTRING_INDEX(@province, ' ', pc), ' ', -1),
  SUBSTRING_INDEX(SUBSTRING_INDEX(@city, ' ', pc), ' ', -1),
  CONCAT(SUBSTRING_INDEX(SUBSTRING_INDEX(@province, ' ', pc), ' ', -1), SUBSTRING_INDEX(SUBSTRING_INDEX(@city, ' ', pc), ' ', -1),
         ELT(1 + r1 DIV 10 % 12, '城东区', '城西区', '城北区', '高新区', '经开区', '新城区',
                       '中心区', '滨江区', '大学城', '商务区', '老城区', '文创区'),
         ELT(1 + r3 % 10, '人民路', '建设路', '解放路', '中山路', '和平路', '幸福路', '朝阳路', '光明路', '文化路', '科技路'),
         r8 DIV 10 + 1, '号',
         ELT(1 + r3 DIV 100 % 6, '小区', '公寓', '花园', '大厦', '广场', '中心'),
         r1 % 30 + 1, '栋', r8 DIV 10 % 30 + 1, '单元', r3 DIV 10 + 1, '室'),
  IF(r4 % 10 < 7, NULL,
     ELT(1 + r4 DIV 10 % 9, '尽快发货，谢谢', '包装请仔细一点', '发顺丰', '可以周末送吗',
                             '放到驿站就行', '不要放门口', '电话联系我', '周末不在家', '自提')),
  IF(st IN (2, 3, 4, 6, 7), LEAST(DATE_ADD(@today, INTERVAL csec * 1000000 + (r2 DIV 10) * 180000 MICROSECOND), CAST(@now AS DATETIME)), NULL),     -- 下单后 30 分钟内
  IF(st IN (3, 4, 6, 7), LEAST(DATE_ADD(@today, INTERVAL csec * 1000000 + 180000000 + (r5 DIV 10 % 10) * 17000000000 MICROSECOND), CAST(@now AS DATETIME)), NULL),    -- 下单后 30 分钟 ~ 48 小时
  IF(st = 4, LEAST(DATE_ADD(@today, INTERVAL csec * 1000000 + 154000000000 + (r3 DIV 10 % 240 + 1) * 3600000000 MICROSECOND), CAST(@now AS DATETIME)), NULL),                 -- 下单后 43 小时 ~ 11 天
  IF(st = 5, ELT(1 + r7 DIV 10 % 5, '不想要了', '拍错了', '地址填错', '价格波动', '与卖家协商一致'), NULL),
  IF(st = 5 AND r6 DIV 100 % 5 < 2, 1, 0),
  LEAST(DATE_ADD(@today, INTERVAL csec SECOND), CAST(@now AS DATETIME)),
  LEAST(DATE_ADD(@today, INTERVAL csec * 1000000 + upd_d MICROSECOND), CAST(@now AS DATETIME))
FROM (
  SELECT rn, r1, r2, r3, r4, r5, r6, r7, r8,
         rn + rn DIV 4                           AS id,     -- 主键每 4 个跳 1 个：400 万行，最大 id 500 万
         CASE WHEN r1 DIV 100 < 5 THEN 1 WHEN r1 DIV 100 < 15 THEN 2 WHEN r1 DIV 100 < 25 THEN 3
              WHEN r1 DIV 100 < 87 THEN 4 WHEN r1 DIV 100 < 97 THEN 5 WHEN r1 DIV 100 < 98 THEN 6 ELSE 7 END AS st,   -- 5/10/10/62/10/1/2 %
         1 + FLOOR(@n_province * POW(r2 / 10000, 1.5)) AS pc,
         199 + r3 * r3 / 333                     AS price,
         IF(r6 % 100 < 15, ROUND((199 + r3 * r3 / 333) * (r7 % 15 + 1) / 100, 2), 0) AS discount,   -- 15% 的订单有 1%~15% 优惠
         (r5 DIV 100 % 14 + 8) * 3600 + (r6 % 100) * 36 - (r8 * r8 * 1095 DIV 100000000) * 86400 AS csec,           -- 下单时间：近 3 年，越近越多
         CASE WHEN r1 DIV 100 >= 25 AND r1 DIV 100 < 87 THEN 154000000000 + (r3 DIV 10 % 240 + 1) * 3600000000      -- 更新时间 = 最后一次状态变化， 再加 1 小时内的零头
              WHEN r1 DIV 100 >= 15 THEN 180000000 + (r5 DIV 10 % 10) * 17000000000
              WHEN r1 DIV 100 < 5 THEN (r2 DIV 10) * 180000 ELSE 0 END + r8 % 3600000 AS upd_d
  FROM (
    SELECT rn,
           (rn * 2654435761 MOD 4294967296) DIV 429497 AS r1,   -- r1~r8：由行号算出的 0~9999 伪随机数，8 路互相独立
           (rn * 2246822507 MOD 4294967296) DIV 429497 AS r2,
           (rn * 3266489909 MOD 4294967296) DIV 429497 AS r3,
           (rn * 668265263 MOD 4294967296) DIV 429497 AS r4,
           (rn * 2166136261 MOD 4294967296) DIV 429497 AS r5,
           (rn * 1540483477 MOD 4294967296) DIV 429497 AS r6,
           (rn * 4283543509 MOD 4294967296) DIV 429497 AS r7,
           (rn * 3301882366 MOD 4294967296) DIV 429497 AS r8
    FROM (
      SELECT CAST(@k * 100000 + s.n + 1 AS SIGNED) AS rn   -- 行号 = 第 @k 批的第 1~10 万行
      FROM _seq s
    ) x
  ) y
) z;

SELECT 't_order' AS `表`, @k + 1 AS `批次`, ROW_COUNT() AS `行数`, NOW(0) AS `时间`;

-- 3.4 t_appraisal：60 万行，6 批

-- t_appraisal：第 1/6 批
SET @k := 0;
INSERT INTO t_appraisal (id, appraisal_no, order_id, goods_id, user_id, appraisal_status, appraisal_result,
                     appraiser_id, appraisal_fee, report_no, barcode, images, conclusion, finished_at, created_at, updated_at)
SELECT
  rn,
  CONCAT('A', LPAD(rn, 11, '0')),
  orno + orno DIV 4,                                                           -- 对应 t_order 里那个带空洞的主键
  1 + (r5 * 2) * (r7 DIV 100) + r1 DIV 10 % 20,
  1 + r2 * (r8 DIV 100) + r3 DIV 10 % 10,
  st,
  CASE WHEN st < 3 THEN NULL WHEN r6 % 100 < 88 THEN 1 WHEN r6 % 100 < 97 THEN 2 ELSE 3 END,
  IF(st < 3, NULL, 1 + r7 DIV 10 % 200),
  CASE r4 % 4 WHEN 0 THEN 0.00 WHEN 1 THEN 19.90 WHEN 2 THEN 39.90 ELSE 99.00 END,
  IF(st >= 3, CONCAT('R', LPAD(rn, 12, '0')), NULL),
  IF(r3 % 5 = 0, NULL,
     CONCAT(LPAD(HEX((rn * 2654435761) MOD 4294967296), 8, '0'),
            LPAD(HEX((rn * 2246822507) MOD 4294967296), 8, '0'))),            -- 16 位十六进制防伪码
  IF(r2 % 10 = 0, NULL,
     JSON_ARRAY(CONCAT('https://img.example.com/appraisal/', rn, '_1.jpg'),
                CONCAT('https://img.example.com/appraisal/', rn, '_2.jpg'),
                CONCAT('https://img.example.com/appraisal/', rn, '_3.jpg'))),
  IF(st < 3, NULL,
     CONCAT(SUBSTRING_INDEX(SUBSTRING_INDEX(@concl, ' ', 1 + r1 DIV 10 % 10), ' ', -1), SUBSTRING_INDEX(SUBSTRING_INDEX(@concl, ' ', 1 + r4 DIV 10 % 10), ' ', -1), SUBSTRING_INDEX(SUBSTRING_INDEX(@concl, ' ', 1 + r5 % @n_concl), ' ', -1), SUBSTRING_INDEX(SUBSTRING_INDEX(@concl, ' ', 1 + r6 DIV 10 % 10), ' ', -1),
            IF(r5 DIV 10 % 50 = 0, REPEAT('详见附件图片。', 60), ''))),
  IF(st >= 3, LEAST(DATE_ADD(@today, INTERVAL csec * 1000000 + (r7 % 168 + 1) * 3600000000 MICROSECOND), CAST(@now AS DATETIME)), NULL),   -- 创建后 1 ~ 168 小时出结论
  LEAST(DATE_ADD(@today, INTERVAL csec SECOND), CAST(@now AS DATETIME)),
  LEAST(DATE_ADD(@today, INTERVAL csec * 1000000 + upd_d MICROSECOND), CAST(@now AS DATETIME))
FROM (
  SELECT rn, r1, r2, r3, r4, r5, r6, r7, r8,
         1 + (r3 * 4) * (r4 DIV 100) + r2 % 40 AS orno,                    -- 订单行号（转成主键见上）
         CASE WHEN r6 DIV 100 < 4 THEN 1 WHEN r6 DIV 100 < 16 THEN 2 WHEN r6 DIV 100 < 96 THEN 3 ELSE 4 END AS st,
         (r1 % 14 + 8) * 3600 + (r5 % 100) * 36 - (r1 * r1 * 1095 DIV 100000000) * 86400 AS csec,          -- 创建时间：近 3 年，越近越多
         CASE WHEN r6 DIV 100 >= 16 THEN (r7 % 168 + 1) * 3600000000 ELSE 0 END + r5 % 3600000 AS upd_d   -- 更新时间 = 出结论时间 + 1 小时内的零头
  FROM (
    SELECT rn,
           (rn * 2654435761 MOD 4294967296) DIV 429497 AS r1,   -- r1~r8：由行号算出的 0~9999 伪随机数，8 路互相独立
           (rn * 2246822507 MOD 4294967296) DIV 429497 AS r2,
           (rn * 3266489909 MOD 4294967296) DIV 429497 AS r3,
           (rn * 668265263 MOD 4294967296) DIV 429497 AS r4,
           (rn * 2166136261 MOD 4294967296) DIV 429497 AS r5,
           (rn * 1540483477 MOD 4294967296) DIV 429497 AS r6,
           (rn * 4283543509 MOD 4294967296) DIV 429497 AS r7,
           (rn * 3301882366 MOD 4294967296) DIV 429497 AS r8
    FROM (
      SELECT CAST(@k * 100000 + s.n + 1 AS SIGNED) AS rn   -- 行号 = 第 @k 批的第 1~10 万行
      FROM _seq s
    ) x
  ) y
) z;

SELECT 't_appraisal' AS `表`, @k + 1 AS `批次`, ROW_COUNT() AS `行数`, NOW(0) AS `时间`;

-- t_appraisal：第 2/6 批
SET @k := 1;
INSERT INTO t_appraisal (id, appraisal_no, order_id, goods_id, user_id, appraisal_status, appraisal_result,
                     appraiser_id, appraisal_fee, report_no, barcode, images, conclusion, finished_at, created_at, updated_at)
SELECT
  rn,
  CONCAT('A', LPAD(rn, 11, '0')),
  orno + orno DIV 4,                                                           -- 对应 t_order 里那个带空洞的主键
  1 + (r5 * 2) * (r7 DIV 100) + r1 DIV 10 % 20,
  1 + r2 * (r8 DIV 100) + r3 DIV 10 % 10,
  st,
  CASE WHEN st < 3 THEN NULL WHEN r6 % 100 < 88 THEN 1 WHEN r6 % 100 < 97 THEN 2 ELSE 3 END,
  IF(st < 3, NULL, 1 + r7 DIV 10 % 200),
  CASE r4 % 4 WHEN 0 THEN 0.00 WHEN 1 THEN 19.90 WHEN 2 THEN 39.90 ELSE 99.00 END,
  IF(st >= 3, CONCAT('R', LPAD(rn, 12, '0')), NULL),
  IF(r3 % 5 = 0, NULL,
     CONCAT(LPAD(HEX((rn * 2654435761) MOD 4294967296), 8, '0'),
            LPAD(HEX((rn * 2246822507) MOD 4294967296), 8, '0'))),            -- 16 位十六进制防伪码
  IF(r2 % 10 = 0, NULL,
     JSON_ARRAY(CONCAT('https://img.example.com/appraisal/', rn, '_1.jpg'),
                CONCAT('https://img.example.com/appraisal/', rn, '_2.jpg'),
                CONCAT('https://img.example.com/appraisal/', rn, '_3.jpg'))),
  IF(st < 3, NULL,
     CONCAT(SUBSTRING_INDEX(SUBSTRING_INDEX(@concl, ' ', 1 + r1 DIV 10 % 10), ' ', -1), SUBSTRING_INDEX(SUBSTRING_INDEX(@concl, ' ', 1 + r4 DIV 10 % 10), ' ', -1), SUBSTRING_INDEX(SUBSTRING_INDEX(@concl, ' ', 1 + r5 % @n_concl), ' ', -1), SUBSTRING_INDEX(SUBSTRING_INDEX(@concl, ' ', 1 + r6 DIV 10 % 10), ' ', -1),
            IF(r5 DIV 10 % 50 = 0, REPEAT('详见附件图片。', 60), ''))),
  IF(st >= 3, LEAST(DATE_ADD(@today, INTERVAL csec * 1000000 + (r7 % 168 + 1) * 3600000000 MICROSECOND), CAST(@now AS DATETIME)), NULL),   -- 创建后 1 ~ 168 小时出结论
  LEAST(DATE_ADD(@today, INTERVAL csec SECOND), CAST(@now AS DATETIME)),
  LEAST(DATE_ADD(@today, INTERVAL csec * 1000000 + upd_d MICROSECOND), CAST(@now AS DATETIME))
FROM (
  SELECT rn, r1, r2, r3, r4, r5, r6, r7, r8,
         1 + (r3 * 4) * (r4 DIV 100) + r2 % 40 AS orno,                    -- 订单行号（转成主键见上）
         CASE WHEN r6 DIV 100 < 4 THEN 1 WHEN r6 DIV 100 < 16 THEN 2 WHEN r6 DIV 100 < 96 THEN 3 ELSE 4 END AS st,
         (r1 % 14 + 8) * 3600 + (r5 % 100) * 36 - (r1 * r1 * 1095 DIV 100000000) * 86400 AS csec,          -- 创建时间：近 3 年，越近越多
         CASE WHEN r6 DIV 100 >= 16 THEN (r7 % 168 + 1) * 3600000000 ELSE 0 END + r5 % 3600000 AS upd_d   -- 更新时间 = 出结论时间 + 1 小时内的零头
  FROM (
    SELECT rn,
           (rn * 2654435761 MOD 4294967296) DIV 429497 AS r1,   -- r1~r8：由行号算出的 0~9999 伪随机数，8 路互相独立
           (rn * 2246822507 MOD 4294967296) DIV 429497 AS r2,
           (rn * 3266489909 MOD 4294967296) DIV 429497 AS r3,
           (rn * 668265263 MOD 4294967296) DIV 429497 AS r4,
           (rn * 2166136261 MOD 4294967296) DIV 429497 AS r5,
           (rn * 1540483477 MOD 4294967296) DIV 429497 AS r6,
           (rn * 4283543509 MOD 4294967296) DIV 429497 AS r7,
           (rn * 3301882366 MOD 4294967296) DIV 429497 AS r8
    FROM (
      SELECT CAST(@k * 100000 + s.n + 1 AS SIGNED) AS rn   -- 行号 = 第 @k 批的第 1~10 万行
      FROM _seq s
    ) x
  ) y
) z;

SELECT 't_appraisal' AS `表`, @k + 1 AS `批次`, ROW_COUNT() AS `行数`, NOW(0) AS `时间`;

-- t_appraisal：第 3/6 批
SET @k := 2;
INSERT INTO t_appraisal (id, appraisal_no, order_id, goods_id, user_id, appraisal_status, appraisal_result,
                     appraiser_id, appraisal_fee, report_no, barcode, images, conclusion, finished_at, created_at, updated_at)
SELECT
  rn,
  CONCAT('A', LPAD(rn, 11, '0')),
  orno + orno DIV 4,                                                           -- 对应 t_order 里那个带空洞的主键
  1 + (r5 * 2) * (r7 DIV 100) + r1 DIV 10 % 20,
  1 + r2 * (r8 DIV 100) + r3 DIV 10 % 10,
  st,
  CASE WHEN st < 3 THEN NULL WHEN r6 % 100 < 88 THEN 1 WHEN r6 % 100 < 97 THEN 2 ELSE 3 END,
  IF(st < 3, NULL, 1 + r7 DIV 10 % 200),
  CASE r4 % 4 WHEN 0 THEN 0.00 WHEN 1 THEN 19.90 WHEN 2 THEN 39.90 ELSE 99.00 END,
  IF(st >= 3, CONCAT('R', LPAD(rn, 12, '0')), NULL),
  IF(r3 % 5 = 0, NULL,
     CONCAT(LPAD(HEX((rn * 2654435761) MOD 4294967296), 8, '0'),
            LPAD(HEX((rn * 2246822507) MOD 4294967296), 8, '0'))),            -- 16 位十六进制防伪码
  IF(r2 % 10 = 0, NULL,
     JSON_ARRAY(CONCAT('https://img.example.com/appraisal/', rn, '_1.jpg'),
                CONCAT('https://img.example.com/appraisal/', rn, '_2.jpg'),
                CONCAT('https://img.example.com/appraisal/', rn, '_3.jpg'))),
  IF(st < 3, NULL,
     CONCAT(SUBSTRING_INDEX(SUBSTRING_INDEX(@concl, ' ', 1 + r1 DIV 10 % 10), ' ', -1), SUBSTRING_INDEX(SUBSTRING_INDEX(@concl, ' ', 1 + r4 DIV 10 % 10), ' ', -1), SUBSTRING_INDEX(SUBSTRING_INDEX(@concl, ' ', 1 + r5 % @n_concl), ' ', -1), SUBSTRING_INDEX(SUBSTRING_INDEX(@concl, ' ', 1 + r6 DIV 10 % 10), ' ', -1),
            IF(r5 DIV 10 % 50 = 0, REPEAT('详见附件图片。', 60), ''))),
  IF(st >= 3, LEAST(DATE_ADD(@today, INTERVAL csec * 1000000 + (r7 % 168 + 1) * 3600000000 MICROSECOND), CAST(@now AS DATETIME)), NULL),   -- 创建后 1 ~ 168 小时出结论
  LEAST(DATE_ADD(@today, INTERVAL csec SECOND), CAST(@now AS DATETIME)),
  LEAST(DATE_ADD(@today, INTERVAL csec * 1000000 + upd_d MICROSECOND), CAST(@now AS DATETIME))
FROM (
  SELECT rn, r1, r2, r3, r4, r5, r6, r7, r8,
         1 + (r3 * 4) * (r4 DIV 100) + r2 % 40 AS orno,                    -- 订单行号（转成主键见上）
         CASE WHEN r6 DIV 100 < 4 THEN 1 WHEN r6 DIV 100 < 16 THEN 2 WHEN r6 DIV 100 < 96 THEN 3 ELSE 4 END AS st,
         (r1 % 14 + 8) * 3600 + (r5 % 100) * 36 - (r1 * r1 * 1095 DIV 100000000) * 86400 AS csec,          -- 创建时间：近 3 年，越近越多
         CASE WHEN r6 DIV 100 >= 16 THEN (r7 % 168 + 1) * 3600000000 ELSE 0 END + r5 % 3600000 AS upd_d   -- 更新时间 = 出结论时间 + 1 小时内的零头
  FROM (
    SELECT rn,
           (rn * 2654435761 MOD 4294967296) DIV 429497 AS r1,   -- r1~r8：由行号算出的 0~9999 伪随机数，8 路互相独立
           (rn * 2246822507 MOD 4294967296) DIV 429497 AS r2,
           (rn * 3266489909 MOD 4294967296) DIV 429497 AS r3,
           (rn * 668265263 MOD 4294967296) DIV 429497 AS r4,
           (rn * 2166136261 MOD 4294967296) DIV 429497 AS r5,
           (rn * 1540483477 MOD 4294967296) DIV 429497 AS r6,
           (rn * 4283543509 MOD 4294967296) DIV 429497 AS r7,
           (rn * 3301882366 MOD 4294967296) DIV 429497 AS r8
    FROM (
      SELECT CAST(@k * 100000 + s.n + 1 AS SIGNED) AS rn   -- 行号 = 第 @k 批的第 1~10 万行
      FROM _seq s
    ) x
  ) y
) z;

SELECT 't_appraisal' AS `表`, @k + 1 AS `批次`, ROW_COUNT() AS `行数`, NOW(0) AS `时间`;

-- t_appraisal：第 4/6 批
SET @k := 3;
INSERT INTO t_appraisal (id, appraisal_no, order_id, goods_id, user_id, appraisal_status, appraisal_result,
                     appraiser_id, appraisal_fee, report_no, barcode, images, conclusion, finished_at, created_at, updated_at)
SELECT
  rn,
  CONCAT('A', LPAD(rn, 11, '0')),
  orno + orno DIV 4,                                                           -- 对应 t_order 里那个带空洞的主键
  1 + (r5 * 2) * (r7 DIV 100) + r1 DIV 10 % 20,
  1 + r2 * (r8 DIV 100) + r3 DIV 10 % 10,
  st,
  CASE WHEN st < 3 THEN NULL WHEN r6 % 100 < 88 THEN 1 WHEN r6 % 100 < 97 THEN 2 ELSE 3 END,
  IF(st < 3, NULL, 1 + r7 DIV 10 % 200),
  CASE r4 % 4 WHEN 0 THEN 0.00 WHEN 1 THEN 19.90 WHEN 2 THEN 39.90 ELSE 99.00 END,
  IF(st >= 3, CONCAT('R', LPAD(rn, 12, '0')), NULL),
  IF(r3 % 5 = 0, NULL,
     CONCAT(LPAD(HEX((rn * 2654435761) MOD 4294967296), 8, '0'),
            LPAD(HEX((rn * 2246822507) MOD 4294967296), 8, '0'))),            -- 16 位十六进制防伪码
  IF(r2 % 10 = 0, NULL,
     JSON_ARRAY(CONCAT('https://img.example.com/appraisal/', rn, '_1.jpg'),
                CONCAT('https://img.example.com/appraisal/', rn, '_2.jpg'),
                CONCAT('https://img.example.com/appraisal/', rn, '_3.jpg'))),
  IF(st < 3, NULL,
     CONCAT(SUBSTRING_INDEX(SUBSTRING_INDEX(@concl, ' ', 1 + r1 DIV 10 % 10), ' ', -1), SUBSTRING_INDEX(SUBSTRING_INDEX(@concl, ' ', 1 + r4 DIV 10 % 10), ' ', -1), SUBSTRING_INDEX(SUBSTRING_INDEX(@concl, ' ', 1 + r5 % @n_concl), ' ', -1), SUBSTRING_INDEX(SUBSTRING_INDEX(@concl, ' ', 1 + r6 DIV 10 % 10), ' ', -1),
            IF(r5 DIV 10 % 50 = 0, REPEAT('详见附件图片。', 60), ''))),
  IF(st >= 3, LEAST(DATE_ADD(@today, INTERVAL csec * 1000000 + (r7 % 168 + 1) * 3600000000 MICROSECOND), CAST(@now AS DATETIME)), NULL),   -- 创建后 1 ~ 168 小时出结论
  LEAST(DATE_ADD(@today, INTERVAL csec SECOND), CAST(@now AS DATETIME)),
  LEAST(DATE_ADD(@today, INTERVAL csec * 1000000 + upd_d MICROSECOND), CAST(@now AS DATETIME))
FROM (
  SELECT rn, r1, r2, r3, r4, r5, r6, r7, r8,
         1 + (r3 * 4) * (r4 DIV 100) + r2 % 40 AS orno,                    -- 订单行号（转成主键见上）
         CASE WHEN r6 DIV 100 < 4 THEN 1 WHEN r6 DIV 100 < 16 THEN 2 WHEN r6 DIV 100 < 96 THEN 3 ELSE 4 END AS st,
         (r1 % 14 + 8) * 3600 + (r5 % 100) * 36 - (r1 * r1 * 1095 DIV 100000000) * 86400 AS csec,          -- 创建时间：近 3 年，越近越多
         CASE WHEN r6 DIV 100 >= 16 THEN (r7 % 168 + 1) * 3600000000 ELSE 0 END + r5 % 3600000 AS upd_d   -- 更新时间 = 出结论时间 + 1 小时内的零头
  FROM (
    SELECT rn,
           (rn * 2654435761 MOD 4294967296) DIV 429497 AS r1,   -- r1~r8：由行号算出的 0~9999 伪随机数，8 路互相独立
           (rn * 2246822507 MOD 4294967296) DIV 429497 AS r2,
           (rn * 3266489909 MOD 4294967296) DIV 429497 AS r3,
           (rn * 668265263 MOD 4294967296) DIV 429497 AS r4,
           (rn * 2166136261 MOD 4294967296) DIV 429497 AS r5,
           (rn * 1540483477 MOD 4294967296) DIV 429497 AS r6,
           (rn * 4283543509 MOD 4294967296) DIV 429497 AS r7,
           (rn * 3301882366 MOD 4294967296) DIV 429497 AS r8
    FROM (
      SELECT CAST(@k * 100000 + s.n + 1 AS SIGNED) AS rn   -- 行号 = 第 @k 批的第 1~10 万行
      FROM _seq s
    ) x
  ) y
) z;

SELECT 't_appraisal' AS `表`, @k + 1 AS `批次`, ROW_COUNT() AS `行数`, NOW(0) AS `时间`;

-- t_appraisal：第 5/6 批
SET @k := 4;
INSERT INTO t_appraisal (id, appraisal_no, order_id, goods_id, user_id, appraisal_status, appraisal_result,
                     appraiser_id, appraisal_fee, report_no, barcode, images, conclusion, finished_at, created_at, updated_at)
SELECT
  rn,
  CONCAT('A', LPAD(rn, 11, '0')),
  orno + orno DIV 4,                                                           -- 对应 t_order 里那个带空洞的主键
  1 + (r5 * 2) * (r7 DIV 100) + r1 DIV 10 % 20,
  1 + r2 * (r8 DIV 100) + r3 DIV 10 % 10,
  st,
  CASE WHEN st < 3 THEN NULL WHEN r6 % 100 < 88 THEN 1 WHEN r6 % 100 < 97 THEN 2 ELSE 3 END,
  IF(st < 3, NULL, 1 + r7 DIV 10 % 200),
  CASE r4 % 4 WHEN 0 THEN 0.00 WHEN 1 THEN 19.90 WHEN 2 THEN 39.90 ELSE 99.00 END,
  IF(st >= 3, CONCAT('R', LPAD(rn, 12, '0')), NULL),
  IF(r3 % 5 = 0, NULL,
     CONCAT(LPAD(HEX((rn * 2654435761) MOD 4294967296), 8, '0'),
            LPAD(HEX((rn * 2246822507) MOD 4294967296), 8, '0'))),            -- 16 位十六进制防伪码
  IF(r2 % 10 = 0, NULL,
     JSON_ARRAY(CONCAT('https://img.example.com/appraisal/', rn, '_1.jpg'),
                CONCAT('https://img.example.com/appraisal/', rn, '_2.jpg'),
                CONCAT('https://img.example.com/appraisal/', rn, '_3.jpg'))),
  IF(st < 3, NULL,
     CONCAT(SUBSTRING_INDEX(SUBSTRING_INDEX(@concl, ' ', 1 + r1 DIV 10 % 10), ' ', -1), SUBSTRING_INDEX(SUBSTRING_INDEX(@concl, ' ', 1 + r4 DIV 10 % 10), ' ', -1), SUBSTRING_INDEX(SUBSTRING_INDEX(@concl, ' ', 1 + r5 % @n_concl), ' ', -1), SUBSTRING_INDEX(SUBSTRING_INDEX(@concl, ' ', 1 + r6 DIV 10 % 10), ' ', -1),
            IF(r5 DIV 10 % 50 = 0, REPEAT('详见附件图片。', 60), ''))),
  IF(st >= 3, LEAST(DATE_ADD(@today, INTERVAL csec * 1000000 + (r7 % 168 + 1) * 3600000000 MICROSECOND), CAST(@now AS DATETIME)), NULL),   -- 创建后 1 ~ 168 小时出结论
  LEAST(DATE_ADD(@today, INTERVAL csec SECOND), CAST(@now AS DATETIME)),
  LEAST(DATE_ADD(@today, INTERVAL csec * 1000000 + upd_d MICROSECOND), CAST(@now AS DATETIME))
FROM (
  SELECT rn, r1, r2, r3, r4, r5, r6, r7, r8,
         1 + (r3 * 4) * (r4 DIV 100) + r2 % 40 AS orno,                    -- 订单行号（转成主键见上）
         CASE WHEN r6 DIV 100 < 4 THEN 1 WHEN r6 DIV 100 < 16 THEN 2 WHEN r6 DIV 100 < 96 THEN 3 ELSE 4 END AS st,
         (r1 % 14 + 8) * 3600 + (r5 % 100) * 36 - (r1 * r1 * 1095 DIV 100000000) * 86400 AS csec,          -- 创建时间：近 3 年，越近越多
         CASE WHEN r6 DIV 100 >= 16 THEN (r7 % 168 + 1) * 3600000000 ELSE 0 END + r5 % 3600000 AS upd_d   -- 更新时间 = 出结论时间 + 1 小时内的零头
  FROM (
    SELECT rn,
           (rn * 2654435761 MOD 4294967296) DIV 429497 AS r1,   -- r1~r8：由行号算出的 0~9999 伪随机数，8 路互相独立
           (rn * 2246822507 MOD 4294967296) DIV 429497 AS r2,
           (rn * 3266489909 MOD 4294967296) DIV 429497 AS r3,
           (rn * 668265263 MOD 4294967296) DIV 429497 AS r4,
           (rn * 2166136261 MOD 4294967296) DIV 429497 AS r5,
           (rn * 1540483477 MOD 4294967296) DIV 429497 AS r6,
           (rn * 4283543509 MOD 4294967296) DIV 429497 AS r7,
           (rn * 3301882366 MOD 4294967296) DIV 429497 AS r8
    FROM (
      SELECT CAST(@k * 100000 + s.n + 1 AS SIGNED) AS rn   -- 行号 = 第 @k 批的第 1~10 万行
      FROM _seq s
    ) x
  ) y
) z;

SELECT 't_appraisal' AS `表`, @k + 1 AS `批次`, ROW_COUNT() AS `行数`, NOW(0) AS `时间`;

-- t_appraisal：第 6/6 批
SET @k := 5;
INSERT INTO t_appraisal (id, appraisal_no, order_id, goods_id, user_id, appraisal_status, appraisal_result,
                     appraiser_id, appraisal_fee, report_no, barcode, images, conclusion, finished_at, created_at, updated_at)
SELECT
  rn,
  CONCAT('A', LPAD(rn, 11, '0')),
  orno + orno DIV 4,                                                           -- 对应 t_order 里那个带空洞的主键
  1 + (r5 * 2) * (r7 DIV 100) + r1 DIV 10 % 20,
  1 + r2 * (r8 DIV 100) + r3 DIV 10 % 10,
  st,
  CASE WHEN st < 3 THEN NULL WHEN r6 % 100 < 88 THEN 1 WHEN r6 % 100 < 97 THEN 2 ELSE 3 END,
  IF(st < 3, NULL, 1 + r7 DIV 10 % 200),
  CASE r4 % 4 WHEN 0 THEN 0.00 WHEN 1 THEN 19.90 WHEN 2 THEN 39.90 ELSE 99.00 END,
  IF(st >= 3, CONCAT('R', LPAD(rn, 12, '0')), NULL),
  IF(r3 % 5 = 0, NULL,
     CONCAT(LPAD(HEX((rn * 2654435761) MOD 4294967296), 8, '0'),
            LPAD(HEX((rn * 2246822507) MOD 4294967296), 8, '0'))),            -- 16 位十六进制防伪码
  IF(r2 % 10 = 0, NULL,
     JSON_ARRAY(CONCAT('https://img.example.com/appraisal/', rn, '_1.jpg'),
                CONCAT('https://img.example.com/appraisal/', rn, '_2.jpg'),
                CONCAT('https://img.example.com/appraisal/', rn, '_3.jpg'))),
  IF(st < 3, NULL,
     CONCAT(SUBSTRING_INDEX(SUBSTRING_INDEX(@concl, ' ', 1 + r1 DIV 10 % 10), ' ', -1), SUBSTRING_INDEX(SUBSTRING_INDEX(@concl, ' ', 1 + r4 DIV 10 % 10), ' ', -1), SUBSTRING_INDEX(SUBSTRING_INDEX(@concl, ' ', 1 + r5 % @n_concl), ' ', -1), SUBSTRING_INDEX(SUBSTRING_INDEX(@concl, ' ', 1 + r6 DIV 10 % 10), ' ', -1),
            IF(r5 DIV 10 % 50 = 0, REPEAT('详见附件图片。', 60), ''))),
  IF(st >= 3, LEAST(DATE_ADD(@today, INTERVAL csec * 1000000 + (r7 % 168 + 1) * 3600000000 MICROSECOND), CAST(@now AS DATETIME)), NULL),   -- 创建后 1 ~ 168 小时出结论
  LEAST(DATE_ADD(@today, INTERVAL csec SECOND), CAST(@now AS DATETIME)),
  LEAST(DATE_ADD(@today, INTERVAL csec * 1000000 + upd_d MICROSECOND), CAST(@now AS DATETIME))
FROM (
  SELECT rn, r1, r2, r3, r4, r5, r6, r7, r8,
         1 + (r3 * 4) * (r4 DIV 100) + r2 % 40 AS orno,                    -- 订单行号（转成主键见上）
         CASE WHEN r6 DIV 100 < 4 THEN 1 WHEN r6 DIV 100 < 16 THEN 2 WHEN r6 DIV 100 < 96 THEN 3 ELSE 4 END AS st,
         (r1 % 14 + 8) * 3600 + (r5 % 100) * 36 - (r1 * r1 * 1095 DIV 100000000) * 86400 AS csec,          -- 创建时间：近 3 年，越近越多
         CASE WHEN r6 DIV 100 >= 16 THEN (r7 % 168 + 1) * 3600000000 ELSE 0 END + r5 % 3600000 AS upd_d   -- 更新时间 = 出结论时间 + 1 小时内的零头
  FROM (
    SELECT rn,
           (rn * 2654435761 MOD 4294967296) DIV 429497 AS r1,   -- r1~r8：由行号算出的 0~9999 伪随机数，8 路互相独立
           (rn * 2246822507 MOD 4294967296) DIV 429497 AS r2,
           (rn * 3266489909 MOD 4294967296) DIV 429497 AS r3,
           (rn * 668265263 MOD 4294967296) DIV 429497 AS r4,
           (rn * 2166136261 MOD 4294967296) DIV 429497 AS r5,
           (rn * 1540483477 MOD 4294967296) DIV 429497 AS r6,
           (rn * 4283543509 MOD 4294967296) DIV 429497 AS r7,
           (rn * 3301882366 MOD 4294967296) DIV 429497 AS r8
    FROM (
      SELECT CAST(@k * 100000 + s.n + 1 AS SIGNED) AS rn   -- 行号 = 第 @k 批的第 1~10 万行
      FROM _seq s
    ) x
  ) y
) z;

SELECT 't_appraisal' AS `表`, @k + 1 AS `批次`, ROW_COUNT() AS `行数`, NOW(0) AS `时间`;

-- ---------------------------------------------------------------------------
-- 4. 特殊场景表造数
-- ---------------------------------------------------------------------------

-- 4.1 类型边界表：整数
INSERT INTO t_type_coverage (case_name, c_tinyint, c_tinyint_u, c_smallint, c_smallint_u, c_mediumint, c_mediumint_u,
                             c_int, c_int_u, c_bigint, c_bigint_u) VALUES
('整数最小值（有符号取下界，无符号取 0）', -128, 0, -32768, 0, -8388608, 0, -2147483648, 0, -9223372036854775808, 0),
('整数最大值（各类型上界）',                127, 255, 32767, 65535, 8388607, 16777215, 2147483647, 4294967295, 9223372036854775807, 18446744073709551615),
('整数全 0',                                0, 0, 0, 0, 0, 0, 0, 0, 0, 0),
('整数负数（无符号列为 0）',               -1, 0, -1, 0, -1, 0, -1, 0, -1, 0),
('BIGINT 超出 INT 范围',                    NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, 3000000000, 9000000000),
('INT UNSIGNED 超出有符号 INT 范围',        NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, 4294967296);

-- 类型边界表：小数 / BIT
INSERT INTO t_type_coverage (case_name, c_float, c_double, c_decimal, c_money) VALUES
('浮点数：无法精确表示的小数',              0.1, 0.1, 0.1, 0.1),
('浮点数：FLOAT 最大值 / DOUBLE 最大值',     3.402823466E+38, 1.7976931348623157E+308, NULL, NULL),
('浮点数：最小正数',                        1.175494351E-38, 2.2250738585072014E-308, NULL, NULL),
('浮点数：超出有效位数（入库即被舍入）',    12345678, 12345678901234567, NULL, NULL),
('浮点数：科学计数法',                      1.5E-10, -2.5E+20, NULL, NULL),
('DECIMAL：最大值',                         NULL, NULL, 99999999999999.999999, 9999999999.99),
('DECIMAL：最小负数',                       NULL, NULL, -99999999999999.999999, -9999999999.99),
('DECIMAL：最小刻度',                       NULL, NULL, 0.000001, 0.01),
('DECIMAL：零与负小数',                     NULL, NULL, -0.123456, -0.5);

INSERT INTO t_type_coverage (case_name, c_bit1, c_bit8) VALUES
('BIT：全 0',                        b'0', b'00000000'),
('BIT：全 1',                        b'1', b'11111111'),
('BIT：交错位 10101010',             b'1', b'10101010'),
('BIT：十六进制字面量 0x5A',         b'0', X'5A');

-- 类型边界表：字符串 / 文本
INSERT INTO t_type_coverage (case_name, c_char, c_varchar, c_tinytext, c_text, c_mediumtext) VALUES
('字符：NULL',                     NULL, NULL, NULL, NULL, NULL),
('字符：空串',                     '', '', '', '', ''),
('字符：取最大长度（VARCHAR 255 字、TEXT 65535 字节、MEDIUMTEXT 1MB）', 'abcdefghij', REPEAT('中', 255), REPEAT('a', 255), REPEAT('中', 21845), REPEAT('a', 1048576)),
('字符：CHAR 尾部空格（入库被裁掉，取出来是 abc）', 'abc       ', 'abc ', 'abc ', NULL, NULL),
('字符：中文 + Emoji（4 字节字符，含肤色修饰、国旗、扩展区汉字）', '中文测试', '中古奢侈品🚀👍🏽🇨🇳𠀋😀', '爱马仕铂金包｜香奈儿CF', '😀😃😄😁😆😅🤣😂🙂🙃😉😊😇', REPEAT('中英文混排 emoji😀。', 30000)),
('字符：引号与反斜杠', '''"', 'It''s a "test" with ''single'' and "double" quotes and a backslash \\', '"quoted"', '路径 C:\\Program Files\\app\\bin\\', REPEAT('''"\\', 100000)),
('字符：换行 / 制表 / 回车 / NUL 等控制字符', 'a\tb\nc\rd', 'line1\nline2\r\nline3\ttabbed\0nul\ZctrlZ\bbk', 'a\0b', 'a\tb\nc\r\nd\0e', NULL),
('字符：SQL / HTML / 模板特殊片段', '<>&''"\\', '<script>alert(''xss'')</script> &lt;b&gt; %_ '' OR 1=1 -- /* */ #{var} ${var} {{tpl}}', '<?php echo 1; ?>', 'SELECT * FROM t WHERE name LIKE ''%a_b%''; -- 注释\n/* 块注释 */', NULL);

-- 字符：零宽空格 / BOM / 不换行空格 / 组合字符（CONVERT(UNHEX(..) USING utf16) = 按 Unicode 码点生成字符，肉眼不可见但 HEX 可见）
INSERT INTO t_type_coverage (case_name, c_varchar, c_tinytext) VALUES
('字符：零宽空格 / BOM / 不换行空格',
 CONCAT('a', CONVERT(UNHEX('200B') USING utf16), 'b', CONVERT(UNHEX('FEFF') USING utf16), 'c', CONVERT(UNHEX('00A0') USING utf16), 'd'),
 CONCAT('e', CONVERT(UNHEX('0301') USING utf16), 'e', CONVERT(UNHEX('0301') USING utf16), '①②③④⑤ ㈱ ﬁ Ⅻ ㎏ ℃ ＡＢＣ１２３'));

-- 类型边界表：二进制
INSERT INTO t_type_coverage (case_name, c_binary, c_varbinary, c_blob) VALUES
('二进制：全 0x00 / 全 0xFF',     X'00000000000000000000000000000000', REPEAT(X'FF', 255), REPEAT(X'FF', 1024)),
('二进制：UUID 形态',             X'0123456789ABCDEF0123456789ABCDEF', X'0123456789ABCDEF0123456789ABCDEF', X'0123456789ABCDEF0123456789ABCDEF'),
('二进制：短值（BINARY(16) 右侧自动补 0x00）', 'abc', 'abc', 'abc'),
('二进制：含全部 256 种字节值（含 0x00）', X'000102030405060708090A0B0C0D0E0F', SUBSTRING(X'000102030405060708090A0B0C0D0E0F101112131415161718191A1B1C1D1E1F202122232425262728292A2B2C2D2E2F303132333435363738393A3B3C3D3E3F404142434445464748494A4B4C4D4E4F505152535455565758595A5B5C5D5E5F606162636465666768696A6B6C6D6E6F707172737475767778797A7B7C7D7E7F808182838485868788898A8B8C8D8E8F909192939495969798999A9B9C9D9E9FA0A1A2A3A4A5A6A7A8A9AAABACADAEAFB0B1B2B3B4B5B6B7B8B9BABBBCBDBEBFC0C1C2C3C4C5C6C7C8C9CACBCCCDCECFD0D1D2D3D4D5D6D7D8D9DADBDCDDDEDFE0E1E2E3E4E5E6E7E8E9EAEBECEDEEEFF0F1F2F3F4F5F6F7F8F9FAFBFCFDFEFF', 1, 255), X'000102030405060708090A0B0C0D0E0F101112131415161718191A1B1C1D1E1F202122232425262728292A2B2C2D2E2F303132333435363738393A3B3C3D3E3F404142434445464748494A4B4C4D4E4F505152535455565758595A5B5C5D5E5F606162636465666768696A6B6C6D6E6F707172737475767778797A7B7C7D7E7F808182838485868788898A8B8C8D8E8F909192939495969798999A9B9C9D9E9FA0A1A2A3A4A5A6A7A8A9AAABACADAEAFB0B1B2B3B4B5B6B7B8B9BABBBCBDBEBFC0C1C2C3C4C5C6C7C8C9CACBCCCDCECFD0D1D2D3D4D5D6D7D8D9DADBDCDDDEDFE0E1E2E3E4E5E6E7E8E9EAEBECEDEEEFF0F1F2F3F4F5F6F7F8F9FAFBFCFDFEFF');

-- 类型边界表：日期时间
INSERT INTO t_type_coverage (case_name, c_date, c_time, c_year, c_datetime, c_datetime3, c_datetime6) VALUES
('日期时间：取下界',              '1000-01-01', '-838:59:59', 1901, '1000-01-01 00:00:00', '1000-01-01 00:00:00.000', '1000-01-01 00:00:00.000000'),
('日期时间：取上界',              '9999-12-31', '838:59:59', 2155, '9999-12-31 23:59:59', '9999-12-31 23:59:59.999', '9999-12-31 23:59:59.999999'),
('日期时间：闰日 / 世纪闰日',     '2024-02-29', '23:59:59.999', 2000, '2024-02-29 23:59:59', '2000-02-29 12:00:00.500', '2024-02-29 23:59:59.999999'),
('日期时间：毫秒 / 微秒精度',     '2026-11-23', '12:34:56.789', 2026, '2026-11-23 12:34:56', '2026-11-23 12:34:56.789', '2026-11-23 12:34:56.789012'),
('日期时间：超过 24 小时的 TIME',  '1970-01-01', '26:00:00.123', 1970, '1970-01-01 00:00:00', '2026-11-23 00:00:00.000', '2026-11-23 00:00:00.000001'),
('日期时间：负的 TIME',           NULL, '-01:00:00.500', NULL, NULL, NULL, NULL);

INSERT INTO t_type_coverage (case_name, c_timestamp, c_timestamp3) VALUES
('TIMESTAMP：下界（会话时区 +08:00，即 UTC 1970-01-01 00:00:01）', '1970-01-01 08:00:01', '1970-01-01 08:00:01.000'),
('TIMESTAMP：上界（2038 问题，即 UTC 2038-01-19 03:14:07）',      '2038-01-19 11:14:07', '2038-01-19 11:14:07.999'),
('TIMESTAMP：普通值',                                             '2026-11-23 12:34:56', '2026-11-23 12:34:56.789'),
('TIMESTAMP：NULL',                                               NULL, NULL);

-- 类型边界表：ENUM / SET / JSON
INSERT INTO t_type_coverage (case_name, c_enum, c_set) VALUES
('ENUM：pending',   'pending',   'red'),
('ENUM：paid',      'paid',      'red,green'),
('ENUM：shipped',   'shipped',   'blue,yellow'),
('ENUM：done',      'done',      'red,green,blue,yellow'),
('ENUM：cancelled', 'cancelled', 'yellow,blue'),
('ENUM / SET：NULL', NULL,       NULL);

INSERT INTO t_type_coverage (case_name, c_json) VALUES
('JSON：对象',       '{"id": 1, "name": "中古包", "price": 12999.99, "in_stock": true, "tags": ["lv", "chanel"], "detail": {"color": "棕色", "size": "25"}, "extra": null}'),
('JSON：数组',       '[1, 2, 3, "a", "b", true, false, null, {"x": 1}, [2, 3]]'),
('JSON：空对象',     '{}'),
('JSON：空数组',     '[]'),
('JSON：字符串标量（含引号和反斜杠）', CAST('"He said \\"hi\\" and C:\\\\path\\\\to"' AS JSON)),
('JSON：数字标量（超出 BIGINT 范围）', '123456789012345678901234567890'),
('JSON：高精度小数与科学计数法', '{"precise": 3.141592653589793238462643383279, "exp": 1.5e300, "neg": -0.0000001}'),
('JSON：true 标量',  'true'),
('JSON：false 标量', 'false'),
('JSON：null 标量',  'null'),
('JSON：键含中文、Emoji、转义字符与空键', '{"品牌": "LV", "emoji😀": "🚀", "a\\"b": "c\\\\d", "": "空键"}'),
('JSON：深层嵌套（数组 30 层 + 对象 20 层）',
 CAST(CONCAT(REPEAT('[', 30), REPEAT('{"deep":', 20), '1', REPEAT('}', 20), REPEAT(']', 30)) AS JSON)),
('JSON：重复键（入库时已被 MySQL 规整）', '{"a": 1, "a": 2}'),
('JSON：大数组（1000 个元素）',
 CAST((SELECT CONCAT('[', GROUP_CONCAT(n ORDER BY n), ']') FROM _seq WHERE n < 1000) AS JSON));

-- 4.2 联合主键表：1 万行
INSERT INTO t_user_favorite (user_id, goods_id, fav_type, remark, created_at)
SELECT 1 + s.n % 2000,
       1 + (s.n DIV 2000) * 1000 + (s.n * 7919 % 1000),
       1 + s.n % 3,
       IF(s.n % 7 = 0, '想入手，等降价', NULL),
       DATE_SUB(@today, INTERVAL (s.n % 1095) * 86400 + s.n * 7919 % 86400 SECOND)   -- 收藏时间：近 3 年内
FROM _seq s
WHERE s.n < 10000;

-- 4.3 无主键表：1 万行，其中最后 200 行与前 200 行完全重复（专门试工具对重复行的处理）
INSERT INTO t_app_feedback (user_id, content, client_ver, created_at)
SELECT 1 + m * 7919 % 1000000,
       ELT(1 + m % 10, '希望能增加品牌筛选', '搜索结果不太准', '鉴定报告希望能导出 PDF', '寄售流程有点长',
                       '闪退过两次', '希望支持深色模式', '物流信息更新不及时', '客服响应很快，点个赞',
                       '价格对比功能很好用', '打开商品详情有点慢'),
       ELT(1 + m % 5, '5.2.0', '5.2.1', '5.3.0', '5.3.2', '5.4.0'),
       DATE_SUB(@today, INTERVAL (m % 365) * 86400 + m * 104729 % 86400 SECOND)      -- 提交时间：近 1 年内
FROM (SELECT s.n % 9800 AS m FROM _seq s WHERE s.n < 10000) f;

-- ---------------------------------------------------------------------------
-- 5.（可选，默认不执行）更容易让迁移工具出错的两种脏数据
--    需要时去掉注释执行；执行后目标端如果同步失败，属于"发现了一个坑"，不是脚本问题
-- ---------------------------------------------------------------------------
-- 5.1 零日期：老库常见，默认 sql_mode 不允许写入，要先临时放开
-- SET SESSION sql_mode = REPLACE(REPLACE(@@sql_mode, 'NO_ZERO_DATE', ''), 'STRICT_TRANS_TABLES', '');
-- INSERT INTO t_type_coverage (case_name, c_date, c_datetime) VALUES ('零日期（0000-00-00，很多工具不支持）', '0000-00-00', '0000-00-00 00:00:00');

-- 5.2 超大行：约 16MB 的 MEDIUMTEXT，要求源库 max_allowed_packet >= 64M（SHOW VARIABLES LIKE 'max_allowed_packet'）
-- INSERT INTO t_type_coverage (case_name, c_mediumtext) VALUES ('超大行（约 16MB）', REPEAT('x', 16777215 - 1024));

-- ---------------------------------------------------------------------------
-- 6. 删辅助表 + 汇总（到这里 cdc_regression 库里只剩 7 张业务表；上面的 ANALYZE 输出可以忽略）
-- ---------------------------------------------------------------------------
DROP TABLE _seq, _digit;

-- 刚灌完的表，information_schema 里的行数和体积是陈旧的，先刷新统计信息
ANALYZE TABLE t_user, t_goods, t_order, t_appraisal, t_type_coverage, t_user_favorite, t_app_feedback;

SELECT 't_user' AS `表名`, COUNT(*) AS `行数` FROM t_user
UNION ALL SELECT 't_goods',          COUNT(*) FROM t_goods
UNION ALL SELECT 't_order',          COUNT(*) FROM t_order
UNION ALL SELECT 't_appraisal',      COUNT(*) FROM t_appraisal
UNION ALL SELECT 't_type_coverage',  COUNT(*) FROM t_type_coverage
UNION ALL SELECT 't_user_favorite',  COUNT(*) FROM t_user_favorite
UNION ALL SELECT 't_app_feedback',   COUNT(*) FROM t_app_feedback;

SELECT TABLE_NAME AS `表名`, TABLE_ROWS AS `估算行数`,
       ROUND(DATA_LENGTH / 1024 / 1024) AS `数据MB`, ROUND(INDEX_LENGTH / 1024 / 1024) AS `索引MB`
FROM information_schema.TABLES
WHERE TABLE_SCHEMA = DATABASE()
ORDER BY DATA_LENGTH + INDEX_LENGTH DESC;

SELECT ROUND(SUM(DATA_LENGTH + INDEX_LENGTH) / 1024 / 1024 / 1024, 2) AS `合计GB`
FROM information_schema.TABLES
WHERE TABLE_SCHEMA = DATABASE();
