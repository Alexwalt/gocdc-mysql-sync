-- =============================================================================
--  源库压力快照：05 脚本运行期间，在【源库】上反复执行（每 10 秒左右一次）
-- =============================================================================
--  只看数据库内部：线程、每秒写入行数、每秒落盘量、锁等待、缓冲池、binlog 位点、cdc-sync 的连接
--  CPU / 内存 / 磁盘 IO 是操作系统层面的，数据库里查不到，要到源库所在主机上看：
--        top -H -p $(pidof mysqld)         CPU：mysqld 各线程的占用
--        vmstat 1                          r 列 = 等待 CPU 的线程数，wa 列 = 等待磁盘的时间占比，free 列 = 剩余内存
--        iostat -x 1                       %util 接近 100 = 磁盘打满，await = 每次 IO 的平均等待毫秒数
--        docker stats --no-stream <容器>   MySQL 跑在容器里时，直接看容器占了多少 CPU 和内存
--  每次执行会采样 5 秒（中间有一次 SLEEP(5)），算出这 5 秒内的平均速率
-- =============================================================================
USE cdc_regression;

SET @t0 := NOW(0);
SET @ins0 := (SELECT VARIABLE_VALUE FROM performance_schema.global_status WHERE VARIABLE_NAME = 'Innodb_rows_inserted');
SET @upd0 := (SELECT VARIABLE_VALUE FROM performance_schema.global_status WHERE VARIABLE_NAME = 'Innodb_rows_updated');
SET @del0 := (SELECT VARIABLE_VALUE FROM performance_schema.global_status WHERE VARIABLE_NAME = 'Innodb_rows_deleted');
SET @wr0  := (SELECT VARIABLE_VALUE FROM performance_schema.global_status WHERE VARIABLE_NAME = 'Innodb_data_written');
SET @log0 := (SELECT VARIABLE_VALUE FROM performance_schema.global_status WHERE VARIABLE_NAME = 'Innodb_os_log_written');
SET @fs0  := (SELECT VARIABLE_VALUE FROM performance_schema.global_status WHERE VARIABLE_NAME = 'Innodb_data_fsyncs');
SET @rd0  := (SELECT VARIABLE_VALUE FROM performance_schema.global_status WHERE VARIABLE_NAME = 'Innodb_data_reads');

DO SLEEP(5);

-- 1. 这 5 秒的吞吐（整个实例，不只是本库）
SELECT NOW(0) AS `时间`,
       ROUND(((SELECT VARIABLE_VALUE FROM performance_schema.global_status WHERE VARIABLE_NAME = 'Innodb_rows_inserted') - @ins0) / 5) AS `每秒插入行`,
       ROUND(((SELECT VARIABLE_VALUE FROM performance_schema.global_status WHERE VARIABLE_NAME = 'Innodb_rows_updated') - @upd0) / 5) AS `每秒更新行`,
       ROUND(((SELECT VARIABLE_VALUE FROM performance_schema.global_status WHERE VARIABLE_NAME = 'Innodb_rows_deleted') - @del0) / 5) AS `每秒删除行`;

-- 2. 这 5 秒的磁盘：数据写入量（含数据文件、undo、doublewrite）、redo 写入量、fsync 次数、物理读次数
SELECT ROUND(((SELECT VARIABLE_VALUE FROM performance_schema.global_status WHERE VARIABLE_NAME = 'Innodb_data_written')   - @wr0)  / 1024 / 1024, 1) AS `数据写入MB`,
       ROUND(((SELECT VARIABLE_VALUE FROM performance_schema.global_status WHERE VARIABLE_NAME = 'Innodb_os_log_written') - @log0) / 1024 / 1024, 1) AS `redo写入MB`,
       (SELECT VARIABLE_VALUE FROM performance_schema.global_status WHERE VARIABLE_NAME = 'Innodb_data_fsyncs') - @fs0  AS `fsync次数`,
       (SELECT VARIABLE_VALUE FROM performance_schema.global_status WHERE VARIABLE_NAME = 'Innodb_data_reads')  - @rd0  AS `物理读次数`;

-- 3. 线程：正在跑的查询数（持续接近 CPU 核数说明算力吃满）、当前连接数、最长的语句跑了多久
SELECT (SELECT VARIABLE_VALUE FROM performance_schema.global_status WHERE VARIABLE_NAME = 'Threads_running') AS `正在执行的线程`,
       (SELECT VARIABLE_VALUE FROM performance_schema.global_status WHERE VARIABLE_NAME = 'Threads_connected') AS `当前连接数`,
       (SELECT MAX(TIME) FROM information_schema.PROCESSLIST WHERE COMMAND <> 'Sleep' AND INFO NOT LIKE '%PROCESSLIST%') AS `最长语句秒数`,
       ROUND(@@innodb_buffer_pool_size / 1024 / 1024 / 1024, 1) AS `缓冲池GB`;

-- 4. 锁与长事务：行锁等待数（大于 0 且在涨 = 有语句在排队）、运行超过 10 秒的事务数、最老事务的秒数
SELECT (SELECT COUNT(*) FROM performance_schema.data_lock_waits) AS `行锁等待`,
       (SELECT COUNT(*) FROM information_schema.INNODB_TRX WHERE TIMESTAMPDIFF(SECOND, trx_started, NOW()) > 10) AS `超10秒事务`,
       (SELECT MAX(TIMESTAMPDIFF(SECOND, trx_started, NOW())) FROM information_schema.INNODB_TRX) AS `最老事务秒数`;

-- 5. 缓冲池：一行一个实例（buffer pool 被分成 8 个）。已用接近 100% 且上面的"物理读次数"开始增大 = 缓冲池不够；
--    脏页多 = 有大量写入还没刷到磁盘
SELECT POOL_ID AS `实例`, ROUND(POOL_SIZE * 16384 / 1024 / 1024) AS `大小MB`, DATABASE_PAGES AS `已用页`,
       ROUND(100 * DATABASE_PAGES / POOL_SIZE, 1) AS `已用%`,
       MODIFIED_DATABASE_PAGES AS `脏页`, ROUND(100 * MODIFIED_DATABASE_PAGES / POOL_SIZE, 1) AS `脏页%`
FROM information_schema.INNODB_BUFFER_POOL_STATS ORDER BY POOL_ID;

-- 6. cdc-sync 的连接：COMMAND 应该是 Binlog Dump / Binlog Dump GTID；TIME 是它已连接的秒数
--    没有这一行 = 任务没在跑（或连的不是这个实例），同步是停着的
SELECT ID, USER, LEFT(HOST, 22) AS `来源`, COMMAND, TIME, STATE FROM information_schema.PROCESSLIST
WHERE COMMAND LIKE 'Binlog%' ORDER BY ID;

-- 7. binlog 当前位点：和 cdc_meta._cdc_progress 里记录的位点对比，相同或非常接近 = 已经追平
SHOW MASTER STATUS;

-- 8. 两边行数是否追平（这一条要两边各跑一次再对比）
SELECT 't_user' AS `表名`, COUNT(*) AS `行数` FROM t_user
UNION ALL SELECT 't_goods', COUNT(*) FROM t_goods
UNION ALL SELECT 't_order', COUNT(*) FROM t_order
UNION ALL SELECT 't_appraisal', COUNT(*) FROM t_appraisal;
