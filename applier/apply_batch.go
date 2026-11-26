package applier

// 落库执行：把一批 ops 在单个数据库事务里提交。
//
// 一个批次对应一个 binlog 事务，整体原子：要么全落，要么全回滚。
// 批次幂等靠 _cdc_applied 的唯一键占位，重放时第二次会撞键直接返回。

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	core "github.com/alexwalt/gocdc-mysql-sync/common"

	"github.com/go-sql-driver/mysql"
)

// TableMetaDB 元数据库名带反引号形式。
func (s *Applier) metaTable(name string) string {
	return core.QuoteIdent(s.Cfg.MetaDB) + "." + core.QuoteIdent(name)
}

// InitMeta 建元数据表。
func (s *Applier) InitMeta(ctx context.Context) error {
	stmts := []string{
		"CREATE DATABASE IF NOT EXISTS " + core.QuoteIdent(s.Cfg.MetaDB) +
			" DEFAULT CHARSET utf8mb4",
		"CREATE TABLE IF NOT EXISTS " + s.metaTable("_cdc_applied") + ` (
			task_id    VARCHAR(64)  NOT NULL,
			batch_id   VARCHAR(128) NOT NULL,
			rows_total INT          NOT NULL DEFAULT 0,
			parts      INT          NOT NULL DEFAULT 1,
			commit_file VARCHAR(128) NOT NULL DEFAULT '',
			commit_pos  BIGINT       NOT NULL DEFAULT 0,
			applied_at DATETIME(3)  NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
			PRIMARY KEY (task_id, batch_id)
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
		"CREATE TABLE IF NOT EXISTS " + s.metaTable("_cdc_progress") + ` (
			task_id       VARCHAR(64)  NOT NULL,
			binlog_file   VARCHAR(128) NOT NULL DEFAULT '',
			binlog_pos    BIGINT       NOT NULL DEFAULT 0,
			batches_total BIGINT       NOT NULL DEFAULT 0,
			rows_total    BIGINT       NOT NULL DEFAULT 0,
			updated_at    DATETIME(3)  NOT NULL DEFAULT CURRENT_TIMESTAMP(3)
			              ON UPDATE CURRENT_TIMESTAMP(3),
			PRIMARY KEY (task_id)
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
		"CREATE TABLE IF NOT EXISTS " + s.metaTable("_cdc_ddl") + ` (
			id         BIGINT       NOT NULL AUTO_INCREMENT,
			task_id    VARCHAR(64)  NOT NULL,
			batch_id   VARCHAR(128) NOT NULL,
			sql_text   MEDIUMTEXT   NOT NULL,
			created_at DATETIME(3)  NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
			PRIMARY KEY (id),
			KEY idx_task (task_id, created_at)
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
	}
	for _, q := range stmts {
		if _, err := s.DB.ExecContext(ctx, q); err != nil {
			return fmt.Errorf("建元数据表失败：%w\nSQL: %s", err, q)
		}
	}
	// 校验 _cdc_applied 的实际索引：建表语句对已存在的表不校验，若表上
	// 被手工加过额外唯一索引，不同 batch_id 撞上会被误判成已处理，整批
	// 数据静默丢失。启动时就喊出来，比上线后丢数据好得多。
	return s.checkAppliedIndexes(ctx)
}

// checkAppliedIndexes 确认 _cdc_applied 上只有预期的主键，没有多余唯一索引。
func (s *Applier) checkAppliedIndexes(ctx context.Context) error {
	rows, err := s.DB.QueryContext(ctx,
		"SHOW INDEX FROM "+s.metaTable("_cdc_applied"))
	if err != nil {
		// 查不到索引信息不阻断启动（部分云代理不支持），但要留下痕迹
		LogErr("无法校验 _cdc_applied 索引结构：%v", err)
		return nil
	}
	defer rows.Close()

	cols, err := rows.Columns()
	if err != nil {
		return nil
	}
	// SHOW INDEX 的列位置：Key_name 下标 2，Non_unique 下标 1
	keyNameIdx, nonUniqueIdx := 2, 1
	for i, c := range cols {
		switch strings.ToLower(c) {
		case "key_name":
			keyNameIdx = i
		case "non_unique":
			nonUniqueIdx = i
		}
	}

	extra := map[string]bool{}
	for rows.Next() {
		vals := make([]sql.RawBytes, len(cols))
		ptrs := make([]any, len(cols))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			return nil
		}
		name := string(vals[keyNameIdx])
		nonUnique := string(vals[nonUniqueIdx])
		if strings.EqualFold(name, "PRIMARY") {
			continue
		}
		if nonUnique == "0" {
			extra[name] = true
		}
	}
	if len(extra) > 0 {
		names := make([]string, 0, len(extra))
		for n := range extra {
			names = append(names, n)
		}
		return fmt.Errorf(
			"_cdc_applied 上存在预期之外的唯一索引 %v。"+
				"不同 batch_id 撞到这些索引时会被误判成「已处理过」，"+
				"导致整批数据静默丢失。请删除这些索引，只保留主键 (task_id, batch_id)", names)
	}
	return nil
}

// ApplyBatch 落库一个批次。返回落库结果。
//
// commitFile/commitPos 是这一批对应的 binlog 位点，用于推进 _cdc_progress。
// pool 非空时从池里借连接（合并批次路径），否则新建。
func (s *Applier) ApplyBatch(ctx context.Context, taskID, batchID string, ops []Op,
	commitFile string, commitPos int64, parts int, conn *sql.Conn) (*ApplyResult, error) {

	// 演练模式：直接返回，不碰数据库（连元数据表也不写，契约见
	// TestDryRunNoDBRequired）。必须在最前面返回——SQL 拼错、约束冲突等
	// 问题只有真执行才会暴露，那就不叫演练了。
	//
	// 状态返回 "applied" 是刻意的：让读取侧正常推进位点，否则演练一轮后
	// 位点没动，正式启动会重放一大段。sink 自己的 _cdc_progress 不推进
	// 是有意为之——演练期间本来就没有数据落库，切正式后两端位点有一个
	// 差值是预期的，不要当故障；需要对齐就先用 cdc-recon 对一次账。
	if s.Cfg.DryRun {
		Log("批次 %s 演练模式：跳过落库（%d 条变更），sink 侧位点不推进", batchID, len(ops))
		CurrentStats.Inc("applied", 1)
		return &ApplyResult{Status: "applied", Rows: 0,
			Ops:    map[string]int{OpCreate: 0, OpUpdate: 0, OpDelete: 0, OpDDL: 0},
			DryRun: true}, nil
	}

	rowsN := 0
	for _, o := range ops {
		if strOf(o["op"]) != OpDDL {
			rowsN++
		}
	}
	t0 := time.Now()

	if conn == nil {
		c, err := s.DB.Conn(ctx)
		if err != nil {
			return nil, fmt.Errorf("建连失败：%w", err)
		}
		conn = c
		defer conn.Close()
	}

	tx, err := conn.BeginTx(ctx, s.txOpts)
	if err != nil {
		return nil, fmt.Errorf("开启事务失败：%w", err)
	}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback()
		}
	}()

	// 第 1 步：占位。先 SELECT 确认再 INSERT——直接靠 1062 判断区分不出
	// 「撞主键」与「撞表上其它唯一索引」，后者会让整批数据在一条业务 SQL
	// 都没执行的情况下被当成已处理，静默丢失。INSERT 的 1062 由
	// isExpectedBatchConflict 按键名二次确认，认不出键名一律当真实错误。
	var exists int
	err = tx.QueryRowContext(ctx,
		"SELECT 1 FROM "+s.metaTable("_cdc_applied")+
			" WHERE task_id=? AND batch_id=? LIMIT 1",
		taskID, batchID).Scan(&exists)
	switch {
	case err == nil:
		// 确实处理过：这是正常的幂等命中
		_ = tx.Rollback()
		committed = true
		return &ApplyResult{Status: "duplicate"}, nil
	case err != sql.ErrNoRows:
		return nil, fmt.Errorf("查 _cdc_applied 失败：%w", err)
	}

	_, err = tx.ExecContext(ctx,
		"INSERT INTO "+s.metaTable("_cdc_applied")+
			" (task_id, batch_id, rows_total, parts, commit_file, commit_pos)"+
			" VALUES (?,?,?,?,?,?)",
		taskID, batchID, rowsN, parts, commitFile, commitPos)
	if err != nil {
		if isDuplicateKey(err) {
			if isExpectedBatchConflict(err) {
				// 并发下两批同时到：另一批刚插入，本批确实是重复
				_ = tx.Rollback()
				committed = true
				return &ApplyResult{Status: "duplicate"}, nil
			}
			// 撞在非预期唯一索引上。绝不能当成幂等命中——
			// 那样这批业务数据会被静默丢弃，位点还会前进。
			return nil, NewApplyError(500, "applied_table_conflict",
				"_cdc_applied 上存在预期之外的唯一冲突（批次 %s）：%s。"+
					"请检查该表是否被加过额外唯一索引，只应保留主键 (task_id, batch_id)",
				batchID, err.Error())
		}
		return nil, fmt.Errorf("写 _cdc_applied 失败：%w", err)
	}

	// 第 2 步：先规划所有语句，再按段批量执行——6000 行逐条 835ms、合并
	// 12 条 55ms，差距全在往返次数。规划阶段就拿到表名与列集，合并按
	// 「同表同列」切段，不用回头解析 SQL。
	var pend []pendingStmt
	counts := map[string]int{OpCreate: 0, OpUpdate: 0, OpDelete: 0, OpDDL: 0}

	for _, op := range ops {
		kind := strOf(op["op"])
		if kind == OpDDL {
			// DDL 也必须过 CDC_SCHEMAS 白名单：早先只有数据行检查，DDL
			// 分支绕过白名单，采集端配置失误时范围外的 DROP TABLE 会在
			// 目标库执行。两端白名单是纵深防御的两层。
			ddlSchema := strOf(op["schema"])
			if !ddlSchemaAllowed(s.Cfg.Schemas, ddlSchema) {
				return nil, NewApplyError(400, "schema_denied",
					"DDL 目标库 %q 不在允许清单内"+
						"（检查 CDC_SCHEMAS 与源端订阅范围是否一致；"+
						"DDL 未携带库名时同样会被拒绝）", ddlSchema)
			}

			// Keep the batch and progress on the normal transaction path. The
			// source still parses the DDL and invalidates its schema cache.
			if s.Cfg.SkipDDL {
				InvalidateMeta()
				continue
			}

			// MySQL 的 DDL 隐式提交当前事务：顺序必须是先提交已攒的数据、
			// 再用独立连接执行 DDL；否则 DDL 失败时前面的变更也已提交、
			// 回滚不回来。
			sqlText := strOf(op["sql"])

			// 先把事务里已攒的数据提交掉，保证 DDL 之前的变更已落盘
			if len(pend) > 0 {
				segCounts, err := s.execPending(ctx, tx, pend)
				if err != nil {
					return nil, err
				}
				for k, v := range segCounts {
					counts[k] += v
				}
				pend = nil
			}
			if err := tx.Commit(); err != nil {
				return nil, fmt.Errorf("DDL 前提交事务失败：%w", err)
			}

			// 用独立连接执行 DDL（不在任何事务里）。
			// schema 从报文里取：binlog 的 DDL 语句不带库名，
			// 必须靠采集端从 QueryEvent.Schema 带过来。
			ddlErr := s.execDDL(ctx, strOf(op["schema"]), sqlText)

			// 记录 DDL（成功或失败都记，失败的附上错误便于排查）
			rec := sqlText
			if ddlErr != nil {
				rec = sqlText + "\n-- 执行失败: " + ddlErr.Error()
			}
			if _, err := s.DB.ExecContext(ctx,
				"INSERT INTO "+s.metaTable("_cdc_ddl")+
					" (task_id, batch_id, sql_text) VALUES (?,?,?)",
				taskID, batchID, rec); err != nil {
				return nil, fmt.Errorf("记录 DDL 失败：%w", err)
			}

			if ddlErr != nil {
				// 撤掉幂等占位：本批已提交过 _cdc_applied，若保留，重放会命中
				// duplicate 直接返回成功，整批（含未执行的 DDL）被跳过，两端结构
				// 永久不一致且不报错。删掉占位后重放会重新执行：DDL 前的数据变更
				// 是幂等的（upsert/按主键删），重复执行安全。
				if _, e := s.DB.ExecContext(ctx,
					"DELETE FROM "+s.metaTable("_cdc_applied")+
						" WHERE task_id=? AND batch_id=?", taskID, batchID); e != nil {
					return nil, fmt.Errorf(
						"DDL 失败后撤销幂等占位失败（批次 %s，需人工处理）：%w", batchID, e)
				}
				// DDL 失败必须让链路停下：结构不一致时继续跑只会刷满日志、
				// 淹没根因。停下 + 告警，人工确认后重放。
				return nil, NewApplyError(409, "ddl_failed",
					"DDL 执行失败（结构不一致，需人工确认）：%s\nSQL: %s",
					ddlErr.Error(), sqlText)
			}

			counts[OpDDL]++
			// 清表结构缓存，后续数据批按新结构处理
			InvalidateMeta()

			// 事务已提交，需要重新开一个继续处理后面的数据变更
			tx, err = conn.BeginTx(ctx, s.txOpts)
			if err != nil {
				return nil, fmt.Errorf("DDL 后重开事务失败：%w", err)
			}
			continue
		}

		db := strOf(op["schema"])
		table := strOf(op["table"])
		if db == "" || table == "" {
			return nil, NewApplyError(400, "bad_op", "记录缺少 schema/table")
		}
		if len(s.Cfg.Schemas) > 0 && !s.Cfg.Schemas[db] {
			return nil, NewApplyError(400, "schema_denied",
				"库 %s 不在允许清单内", db)
		}

		// 复用本事务连接读表结构：并发组已各占 1 个连接，28 组同时缓存
		// 未命中最坏要 56 个、超池上限 32，后到的组阻塞在借连接上，连带
		// 拖住 HTTP handler。
		m, err := s.loadMetaOn(ctx, conn, db, table)
		if err != nil {
			return nil, err
		}
		if !m.HasPK() {
			return nil, NewApplyError(409, "no_pk",
				"%s.%s 没有主键，无法保证幂等与删除定位", db, table)
		}

		pr, err := s.PlanOp(ctx, op, m, db, table)
		if err != nil {
			return nil, err
		}
		if pr.SQL == "" {
			continue
		}
		pend = append(pend, pendingStmt{
			action: pr.Action, db: db, table: table,
			pk: m.PK, cols: pr.Cols,
			sql: pr.SQL, args: pr.Args,
		})
	}

	execCounts, err := s.execPending(ctx, tx, pend)
	if err != nil {
		return nil, err
	}
	for k, v := range execCounts {
		counts[k] += v
	}

	// 第 3 步：位点。异步模式（Progress != nil）提交后投队列，同步模式在
	// 同一事务里推进；两条路径互斥。异步必须在 Commit 之后投递：提前投递
	// 的话事务回滚了位点却已进队，位点前进而数据没落库，中间那批永久丢失。
	if !s.Cfg.SkipProgress && s.Progress == nil {
		if err := s.advanceProgress(ctx, tx, taskID, commitFile, commitPos, rowsN); err != nil {
			return nil, err
		}
	}

	// 第 4 步：提交
	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("提交失败：%w", err)
	}
	committed = true

	// 第 5 步：异步模式的位点投递（必须在 Commit 之后，原因见第 3 步）。
	// Submit 队列满时非阻塞丢弃并计数（见 ProgressQueue.Submit），只有
	// 队列已关闭（停机中）才返回 false——此时位点不推进是正确的，重启会
	// 从上一个已落库位点重放，批次幂等挡住重复。
	if s.Progress != nil && !s.Cfg.SkipProgress {
		if !s.Progress.Submit(ProgressUpdate{
			TaskID: taskID, File: commitFile, Pos: commitPos, Rows: rowsN,
		}) {
			s.Metrics.Inc("cdc_apply_progress_dropped_total", nil, 1)
		}
	}

	cost := time.Since(t0)
	s.Metrics.Observe("cdc_apply_apply_seconds", nil, cost.Seconds())
	total := 0
	for _, v := range counts {
		total += v
	}
	s.Metrics.Set("cdc_apply_last_batch_rows", nil, float64(total))

	// 这三个写入在并发组线程里执行，必须走原子封装
	CurrentStats.Inc("rows", int64(total))
	CurrentStats.Inc("applied", 1)
	CurrentStats.SetStr("last_batch_id", batchID)

	for _, k := range []string{OpCreate, OpUpdate, OpDelete, OpDDL} {
		if v := counts[k]; v > 0 {
			s.Metrics.Inc("cdc_apply_rows_total", map[string]string{"op": k}, float64(v))
		}
	}

	Log("批次 %s 落库 %d 行（c=%d u=%d d=%d ddl=%d）耗时 %.3fs",
		batchID, total, counts[OpCreate], counts[OpUpdate], counts[OpDelete],
		counts[OpDDL], cost.Seconds())

	return &ApplyResult{
		Status: "applied",
		Rows:   total,
		Ops:    counts,
		Cost:   float64(int64(cost.Seconds()*1000)) / 1000,
	}, nil
}

// ApplyResult 落库结果。
type ApplyResult struct {
	Status string
	Rows   int
	Ops    map[string]int
	Cost   float64
	// DryRun 为真表示这一批只是演练、没有真正落库。
	// 应答里带上它，让采集端与排障的人能区分「真的写进去了」与「只是过了流程」。
	DryRun bool
}

// 确定性失败的错误码。
//
// 按错误码分类，不按字符串匹配：字符串匹配漏过两次（大小写、MySQL 8 新措辞），
// 后果都是确定性失败被归成 5xx 无限重试、链路停摆。驱动只给错误码不给异常
// 类型，所以按错误码分类。
//
// 错误码的含义：
//
//	1054  列不存在                    结构问题，补 DDL 后可解
//	1146  表不存在                    同上
//	1049  库不存在                    同上
//	1364  列没有默认值                结构问题
//	1264  数值越界                    数据问题，重放结果不变
//	1406  数据超长                    同上
//	1366  非法值                      同上
//	1292  数据被截断                  同上
//	1048  列不能为 NULL               同上
//	1062  主键/唯一键冲突             同上
//	1452  外键约束失败                同上
//	3819  Check 约束失败              同上
//	1265  数据被截断（旧版本用这个）  同上
var deterministicErrs = map[uint16]struct {
	code   int
	reason string
}{
	1054: {409, "ddl_mismatch"},
	1146: {409, "ddl_mismatch"},
	1049: {409, "ddl_mismatch"},
	1364: {409, "ddl_mismatch"},
	1264: {409, "bad_data"},
	1406: {409, "bad_data"},
	1366: {409, "bad_data"},
	1292: {409, "bad_data"},
	1048: {409, "bad_data"},
	1062: {409, "bad_data"},
	1452: {409, "bad_data"},
	3819: {409, "bad_data"},
	1265: {409, "bad_data"},
}

// 临时性失败的错误码：死锁、锁等待。并发落库时死锁是正常现象，重试一次就过，
// 归成 4xx 会让采集端直接退出等人工。
var transientErrs = map[uint16]bool{
	1213: true, // Deadlock found
	1205: true, // Lock wait timeout exceeded
}

// classifyExecError 把数据库错误映射成 ApplyError：4xx 让采集端停下等人，
// 5xx 让它重试。误判代价不对称——误判成临时故障会无限退避、位点不动、
// 所有表一起停摆。所以未知错误默认 5xx（宁可卡住让人发现），能确定的
// 都归到 4xx。
func (s *Applier) classifyExecError(err error, db, table string, op Op) error {
	msg := err.Error()
	code, _ := mysqlErr(err)

	// 结构类：清缓存后拒批——不清的话 TTL 内仍用旧列清单，补完 DDL 也没效果。
	if c, ok := deterministicErrs[code]; ok && c.reason == "ddl_mismatch" {
		InvalidateMeta()
		return NewApplyError(c.code, c.reason,
			"目标端表结构与报文不匹配（%s.%s）：%s", db, table, msg)
	}

	// 数据类：重试同样的数据必然再失败
	if c, ok := deterministicErrs[code]; ok {
		return NewApplyError(c.code, c.reason,
			"%s.%s 写入失败（数据本身不合法，重试无用）：%s", db, table, msg)
	}

	// 临时性：交给采集端重试
	if transientErrs[code] || isDeadlock(err) {
		return NewApplyError(500, "apply_failed",
			"%s.%s 临时性锁冲突，可重试：%s", db, table, msg)
	}

	// 拿不到错误码时退回字符串匹配（兜底：代理层会包掉错误码但保留消息）；
	// 一律转小写，MySQL 报错大小写不统一。
	lower := strings.ToLower(msg)

	if strings.Contains(lower, "unknown column") ||
		strings.Contains(lower, "doesn't exist") ||
		strings.Contains(lower, "does not exist") {
		InvalidateMeta()
		return NewApplyError(409, "ddl_mismatch",
			"目标端表结构与报文不匹配（%s.%s）：%s", db, table, msg)
	}

	for _, pat := range []string{
		"out of range", "data too long", "incorrect",
		"cannot be null", "duplicate entry", "data truncated",
		"invalid", "constraint fails", "is violated",
	} {
		if strings.Contains(lower, pat) {
			return NewApplyError(409, "bad_data",
				"%s.%s 写入失败（数据本身不合法，重试无用）：%s", db, table, msg)
		}
	}

	if strings.Contains(lower, "lock wait timeout") ||
		strings.Contains(lower, "deadlock") {
		return NewApplyError(500, "apply_failed",
			"%s.%s 临时性锁冲突，可重试：%s", db, table, msg)
	}

	return NewApplyError(500, "apply_failed",
		"合并批次落库失败（%s.%s）：%s", db, table, msg)
}

// advanceProgress 更新任务位点，只允许前进。
//
// 拆成两条语句：计数无条件累加，位点有条件更新。混在一条
// ON DUPLICATE KEY UPDATE 里要用两遍同样的 IF 表达式，改一处容易漏另一处。
func (s *Applier) advanceProgress(ctx context.Context, tx *sql.Tx,
	taskID, file string, pos int64, rows int) error {

	tbl := s.metaTable("_cdc_progress")

	// 先保证行存在
	if _, err := tx.ExecContext(ctx,
		"INSERT INTO "+tbl+" (task_id, binlog_file, binlog_pos, batches_total, rows_total)"+
			" VALUES (?,?,?,1,?)"+
			" ON DUPLICATE KEY UPDATE"+
			"  batches_total = batches_total + 1,"+
			"  rows_total = rows_total + VALUES(rows_total)",
		taskID, file, pos, rows); err != nil {
		return fmt.Errorf("累加位点计数失败：%w", err)
	}

	// 再单独推进位点，只前进不后退：迟到的重放批次不能把位点改小。
	// 比较用 (file, pos) 二元组：file 大即前进；同 file 比 pos。
	if _, err := tx.ExecContext(ctx,
		"UPDATE "+tbl+" SET binlog_file=?, binlog_pos=?"+
			" WHERE task_id=? AND (binlog_file < ? OR (binlog_file = ? AND binlog_pos < ?))",
		file, pos, taskID, file, file, pos); err != nil {
		return fmt.Errorf("推进位点失败：%w", err)
	}
	return nil
}

// AdvanceProgressSync 直接落库一次位点（供异步队列使用）。
//
// 两条 SQL 必须在同一个事务里：早先是两次独立 Exec，队列失败重投会让计数
// 重复累加，_cdc_progress 的 batches_total/rows_total 系统性偏高且无法事后
// 校正。包进事务后要么计数和位点一起生效、要么都不生效。位点 UPDATE 自带
// WHERE 位点更小的条件，天然幂等。
func (s *Applier) AdvanceProgressSync(ctx context.Context, u ProgressUpdate) error {
	tbl := s.metaTable("_cdc_progress")

	tx, err := s.DB.BeginTx(ctx, s.txOpts)
	if err != nil {
		return fmt.Errorf("位点事务开启失败：%w", err)
	}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback()
		}
	}()

	if _, err := tx.ExecContext(ctx,
		"INSERT INTO "+tbl+" (task_id, binlog_file, binlog_pos, batches_total, rows_total)"+
			" VALUES (?,?,?,1,?)"+
			" ON DUPLICATE KEY UPDATE"+
			"  batches_total = batches_total + 1,"+
			"  rows_total = rows_total + VALUES(rows_total)",
		u.TaskID, u.File, u.Pos, u.Rows); err != nil {
		return fmt.Errorf("累加位点计数失败：%w", err)
	}

	if _, err := tx.ExecContext(ctx,
		"UPDATE "+tbl+" SET binlog_file=?, binlog_pos=?"+
			" WHERE task_id=? AND (binlog_file < ? OR (binlog_file = ? AND binlog_pos < ?))",
		u.File, u.Pos, u.TaskID, u.File, u.File, u.Pos); err != nil {
		return fmt.Errorf("推进位点失败：%w", err)
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("位点提交失败：%w", err)
	}
	committed = true
	return nil
}

// ApplyMerged 落库一个合并批次（一次请求带多个 binlog 事务）。
//
// 先按位点排序，再按行冲突分组。批内只要有一个行集不可判定的事务，整批
// 退化成单个 StrictOrder 组串行执行（见 GroupForConcurrency）；否则独占组
// 先串行跑完，普通组并行。
func (s *Applier) ApplyMerged(ctx context.Context, taskID string, items []*TxnItem) ([]*ItemResult, error) {
	// 批内事务必须按 binlog 位点排序：落库正确性依赖「同一行的事务按 binlog
	// 顺序执行」，分组可能把同行事务放进不同组并发，谁最后提交是随机的
	// （实测同行 stock_status 从 20 回退成 10 且无报错）。采集端发来的顺序
	// 不可信（攒批、重试、分片重发都可能打乱），必须自己排；已排好时
	// SliceStable 不改变任何相对位置。
	sortItemsByPos(items)

	groups, err := s.GroupForConcurrency(ctx, items)
	if err != nil {
		return nil, err
	}

	results := make([]*ItemResult, len(items))
	idxOf := make(map[*TxnItem]int, len(items))
	for i, it := range items {
		idxOf[it] = i
	}

	s.Metrics.Inc("cdc_apply_merged_groups", nil, float64(len(groups)))

	runGroup := func(g *Group) {
		var conn *sql.Conn
		var connErr error
		conn, connErr = s.DB.Conn(ctx)
		if connErr != nil {
			for _, it := range g.Items {
				results[idxOf[it]] = &ItemResult{BatchID: it.BatchID, Err: connErr}
			}
			return
		}
		defer conn.Close()

		for _, it := range g.Items {
			res, err := s.ApplyBatch(ctx, taskID, it.BatchID, it.Ops,
				it.CommitFile, it.CommitPos, it.Parts, conn)
			if err != nil {
				results[idxOf[it]] = &ItemResult{BatchID: it.BatchID, Err: err}
				// 同组意味着与前一个有行交集或都不可判定，前面失败继续跑
				// 后面的很可能在同一行重复踩错，整组停下。
				break
			}
			results[idxOf[it]] = &ItemResult{BatchID: it.BatchID, Result: res}
		}
	}

	// 严格顺序组：组内已按位点排序，串行执行完直接返回。批内有不可判定
	// 事务时这是唯一正确路径——后面的普通事务必须看到前面落库后的状态，
	// 而不是并行抢行的随机结果。
	for _, g := range groups {
		if g.StrictOrder {
			runGroup(g)
			for i, it := range items {
				if results[i] == nil {
					results[i] = &ItemResult{BatchID: it.BatchID,
						Err: NewApplyError(500, "apply_failed", "事务 %s 未被执行", it.BatchID)}
				}
			}
			return results, nil
		}
	}

	var wildGroups, normGroups []*Group
	for _, g := range groups {
		if g.Wildcard {
			wildGroups = append(wildGroups, g)
		} else {
			normGroups = append(normGroups, g)
		}
	}

	// 独占组先串行。走到这里说明批内没有 wildcard（有的话上面已整批串行
	// 返回），wildGroups 只可能为空；保留是兼容将来「独占但不需严格顺序」
	// 的组类型。
	for _, g := range wildGroups {
		runGroup(g)
	}
	// 正常组并行，并发数受连接池约束：无限制按组起 goroutine 时，64 组抢
	// 32 连接全部阻塞在 db.Conn 上，位点消费线程也抢不到连接，队列填满后
	// 所有路径互等、采集端 30s 超时。信号量把并发压到池以内；留 4 个连接
	// 给位点消费与元数据查询，避免被落库饿死。
	maxParallel := s.Cfg.MaxOpenConns - 4
	if maxParallel < 4 {
		maxParallel = 4
	}
	if configured := s.Cfg.ApplyConcurrency; configured > 0 && configured < maxParallel {
		maxParallel = configured
	}
	sem := make(chan struct{}, maxParallel)
	var wg sync.WaitGroup
	for _, g := range normGroups {
		wg.Add(1)
		go func(g *Group) {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			runGroup(g)
		}(g)
	}
	wg.Wait()

	// 防御：任何一项没有结果说明漏了，不能当成成功
	for i, it := range items {
		if results[i] == nil {
			results[i] = &ItemResult{BatchID: it.BatchID,
				Err: NewApplyError(500, "apply_failed", "事务 %s 未被执行", it.BatchID)}
		}
	}
	return results, nil
}

// ItemResult 单个事务的落库结果。
type ItemResult struct {
	BatchID string
	Result  *ApplyResult
	Err     error
}

// ---------------------------------------------------------------------------
// MySQL 错误识别
// ---------------------------------------------------------------------------

// mysqlErr 从错误里取 (错误码, 消息)。
//
// 必须用 errors.As，不能直接类型断言：错误码分类是故障处置策略（4xx 停人、
// 5xx 重试）的基石，而链路里错误常被包装（云网关包一层、fmt.Errorf %w、
// ErrBadConn 重试包装），直接断言只能命中未包装的 *mysql.MySQLError，
// 漏判会让确定性失败被无限重试。
func mysqlErr(err error) (uint16, string) {
	if err == nil {
		return 0, ""
	}
	var me *mysql.MySQLError
	if errors.As(err, &me) && me != nil {
		return me.Number, err.Error()
	}
	// 某些实现（含测试替身）只实现 Number() 而不返回 *MySQLError：
	// 仍走一次解包后的接口断言，覆盖被包装的这类错误。
	var numbered interface{ Number() uint16 }
	if errors.As(err, &numbered) {
		return numbered.Number(), err.Error()
	}
	return 0, err.Error()
}

// isDuplicateKey 判断是否唯一键冲突（1062）。
func isDuplicateKey(err error) bool {
	if code, msg := mysqlErr(err); code == 1062 {
		return true
	} else if strings.Contains(msg, "Duplicate entry") {
		return true
	}
	return false
}

// isExpectedBatchConflict 判断 1062 是不是撞在预期的主键 (task_id, batch_id) 上。
//
// _cdc_applied 用 CREATE TABLE IF NOT EXISTS 建表、不校验既有结构：若表上
// 残留别的唯一索引，不同 batch_id 撞上同样返回 1062——此时整批业务 SQL 一条
// 没执行却被当成已处理，位点前进、数据永久丢失且无告警。所以必须看报错里
// 的键名（for key 'PRIMARY'），认不出键名按不可信处理，宁可报错也不静默吞批。
func isExpectedBatchConflict(err error) bool {
	if !isDuplicateKey(err) {
		return false
	}
	msg := err.Error()

	// MySQL 报错形如：... for key 'PRIMARY' 或 ... for key 'tbl.PRIMARY'
	idx := strings.LastIndex(msg, "for key ")
	if idx < 0 {
		// 拿不到键名：无法确认撞的是主键，保守地不当作幂等命中
		return false
	}
	keyPart := msg[idx+len("for key "):]
	keyPart = strings.TrimSpace(keyPart)
	// 去掉可能的引号与类型后缀（如 "'PRIMARY'" / "`tbl.PRIMARY`"）
	keyPart = strings.Trim(keyPart, "'\"` ")
	// 取最后一段（去掉 "表名." 前缀）
	if dot := strings.LastIndex(keyPart, "."); dot >= 0 {
		keyPart = keyPart[dot+1:]
	}
	keyPart = strings.Trim(keyPart, "'\"` ")
	return strings.EqualFold(keyPart, "PRIMARY")
}

// isDeadlock 判断是否死锁（1213）。临时性错误，可重试。
func isDeadlock(err error) bool {
	if code, _ := mysqlErr(err); code == 1213 {
		return true
	}
	return strings.Contains(err.Error(), "Deadlock found")
}

// SortOps 按位点排序 ops，保证执行顺序与 binlog 一致。
//
// 同一事务内的多条 op 顺序不能乱：后一条可能依赖前一条的结果
// （先插父行再插子行，或先更新再删除）。
func SortOps(ops []Op) {
	sort.SliceStable(ops, func(i, j int) bool {
		return strOf(ops[i]["pos"]) < strOf(ops[j]["pos"])
	})
}

// PurgeApplied 删掉过期的 _cdc_applied 记录。
//
// 保留期必须大于「最长可能的崩溃重放跨度」：删掉记录后，迟到的重放批次
// 会被当成新批次再执行一遍。upsert 让它幂等，但 DELETE 类操作会重复生效，
// 所以默认不清理（AppliedRetainDays=0）。
func (s *Applier) PurgeApplied(ctx context.Context) (int64, error) {
	if s.Cfg.AppliedRetainDays <= 0 {
		return 0, nil
	}
	cutoff := time.Now().AddDate(0, 0, -s.Cfg.AppliedRetainDays)
	res, err := s.DB.ExecContext(ctx,
		"DELETE FROM "+s.metaTable("_cdc_applied")+" WHERE applied_at < ? LIMIT 5000",
		cutoff)
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}
