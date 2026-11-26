package source

// 表结构缓存与攒批队列。
//
// 表结构缓存只取两样东西：列名（按序号）与主键列序号。不取类型——类型在
// 接收端按目标库自己的定义来判断，采集端不需要。

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"sync"
	"time"

	core "github.com/alexwalt/gocdc-mysql-sync/common"
)

// TableMetaInfo 采集端需要的表信息。
type TableMetaInfo struct {
	Columns   []string // 按 ORDINAL_POSITION 排序
	PKIdx     int      // 单列主键的序号，-1 表示没有或复合主键
	UpdatedAt time.Time

	// ColTypes 与 Columns 一一对应，存 DATA_TYPE（小写）。
	//
	// 必须有列类型：go-mysql 解出的行事件里 VARCHAR/TEXT/BLOB/BIT 全是
	// []byte，从值分不出文本与二进制；一律转 hex 会让 TEXT 列中文变成
	// 十六进制文本（全量回归 20 张表对不上）。有类型才能区分：文本按
	// UTF-8 还原，二进制才转 hex（见 IsTextColumn）。
	ColTypes []string
}

// IsTextColumn 判断第 idx 列是否为文本类型（值要按 UTF-8 还原而不是转 hex）。
//
// 拿不到类型信息时返回 false——即退回旧行为（转 hex）。
// 这个方向的取舍：宁可指纹对不上被人发现，也不要静默写坏数据。
func (m *TableMetaInfo) IsTextColumn(idx int) bool {
	if m == nil || idx < 0 || idx >= len(m.ColTypes) {
		return false
	}
	switch strings.ToLower(m.ColTypes[idx]) {
	case "char", "varchar", "tinytext", "text", "mediumtext", "longtext",
		"enum", "set", "json":
		return true
	}
	return false
}

var (
	tableMu    sync.RWMutex
	tableCache = map[string]*TableMetaInfo{}

	// srcDB 源库连接，用于查 information_schema
	srcDB   *sql.DB
	srcDBMu sync.Mutex
)

// SetSourceDB 注入源库连接。
func SetSourceDB(db *sql.DB) {
	srcDBMu.Lock()
	defer srcDBMu.Unlock()
	srcDB = db
}

// InvalidateTableCache 清表结构缓存。收到 DDL 时调用。
func InvalidateTableCache() {
	tableMu.Lock()
	defer tableMu.Unlock()
	tableCache = map[string]*TableMetaInfo{}
}

// TableColumns 取列名（按序号）。
func TableColumns(schema, table string) []string {
	if m := tableMeta(schema, table); m != nil {
		return m.Columns
	}
	return nil
}

// TableColumnsErr 取列名，查询失败时返回错误而不是 nil。
//
// 推送路径必须用这个版本：nil 会让调用方退化成 __col_N，把「查询失败」
// 伪装成「表结构未知」，进而推出一批接收端必然拒批的数据。
func TableColumnsErr(schema, table string) ([]string, error) {
	m, err := tableMetaErr(schema, table)
	if err != nil {
		return nil, err
	}
	if m == nil {
		return nil, nil
	}
	return m.Columns, nil
}

// TablePKIndex 取主键列序号。-1 表示没有主键或复合主键。
func TablePKIndex(schema, table string) int {
	if m := tableMeta(schema, table); m != nil {
		return m.PKIdx
	}
	return -1
}

// tableMeta 读缓存，未命中则查库。
//
// 查询失败必须返回 error 而不是 nil：调用方拿不到列名会退化成 __col_N 推给
// 接收端，被按 column_missing 拒批、采集端退出——一次 information_schema
// 抖动就能让同步停摆。「查询失败」与「表不存在」必须区分开（见 tableMetaErr）。
func tableMeta(schema, table string) *TableMetaInfo {
	m, _ := tableMetaErr(schema, table)
	return m
}

// tableMetaErr 与 tableMeta 相同，但把查询失败作为错误返回。
//
// 返回 nil, nil 表示「表不存在」（information_schema 里查不到该表的任何列）。
// 返回 nil, err 表示查询本身失败——这种情况不应该让上层去猜列名。
func tableMetaErr(schema, table string) (*TableMetaInfo, error) {
	key := schema + "." + table

	tableMu.RLock()
	if m, ok := tableCache[key]; ok {
		tableMu.RUnlock()
		return m, nil
	}
	tableMu.RUnlock()

	srcDBMu.Lock()
	db := srcDB
	srcDBMu.Unlock()
	if db == nil {
		return nil, fmt.Errorf("源库连接未初始化")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	rows, err := db.QueryContext(ctx,
		"SELECT COLUMN_NAME, DATA_TYPE FROM information_schema.COLUMNS "+
			"WHERE TABLE_SCHEMA=? AND TABLE_NAME=? ORDER BY ORDINAL_POSITION",
		schema, table)
	if err != nil {
		LogErr("查表结构失败 %s：%v", key, err)
		return nil, fmt.Errorf("查表结构 %s：%w", key, err)
	}
	defer rows.Close()

	m := &TableMetaInfo{PKIdx: -1, UpdatedAt: time.Now()}
	for rows.Next() {
		var c, dt string
		if err := rows.Scan(&c, &dt); err != nil {
			LogErr("扫描表结构失败 %s：%v", key, err)
			return nil, fmt.Errorf("扫描表结构 %s：%w", key, err)
		}
		m.Columns = append(m.Columns, c)
		m.ColTypes = append(m.ColTypes, dt)
	}
	// 遍历结束后必须检查 Rows.Err：网络中断时 Next 会静默返回 false，
	// 不检查就把「读到一半断开」当成「表没有列」。
	if err := rows.Err(); err != nil {
		LogErr("遍历表结构失败 %s：%v", key, err)
		return nil, fmt.Errorf("遍历表结构 %s：%w", key, err)
	}
	if len(m.Columns) == 0 {
		// 表不存在：这是明确的语义，不是错误
		return nil, nil
	}

	pkRows, err := db.QueryContext(ctx,
		"SELECT COLUMN_NAME FROM information_schema.STATISTICS "+
			"WHERE TABLE_SCHEMA=? AND TABLE_NAME=? AND INDEX_NAME='PRIMARY' "+
			"ORDER BY SEQ_IN_INDEX", schema, table)
	if err == nil {
		var pkCols []string
		for pkRows.Next() {
			var c string
			if pkRows.Scan(&c) == nil {
				pkCols = append(pkCols, c)
			}
		}
		pkRows.Close()
		// 只有单列主键才给序号。复合主键的冲突判定需要多列组合，
		// 采集端不做（判定在接收端做），这里给 -1 表示「不确定」。
		if len(pkCols) == 1 {
			for i, c := range m.Columns {
				if c == pkCols[0] {
					m.PKIdx = i
					break
				}
			}
		}
	}

	tableMu.Lock()
	tableCache[key] = m
	tableMu.Unlock()
	return m, nil
}

// ---------------------------------------------------------------------------
// 攒批队列
// ---------------------------------------------------------------------------

// TxnItem 一个待发事务。
type TxnItem struct {
	BatchID    string
	Ops        []Rec
	CommitFile string
	CommitPos  int64
	PlainBytes int
}

// enqueueTxn 把已提交事务放进队列。返回是否入队（空 ops 不入队）。
func (s *Subscriber) enqueueTxn(item *TxnItem) bool {
	if len(item.Ops) == 0 {
		return false
	}
	s.pendMu.Lock()
	defer s.pendMu.Unlock()
	s.pending = append(s.pending, item)
	s.pendingBytes += item.PlainBytes
	if s.pendingSince.IsZero() {
		s.pendingSince = time.Now()
	}
	Metrics.Set("cdc_source_pending_txns", nil, float64(len(s.pending)))
	return true
}

// shouldFlush 判断是否该发出去。
//
// 三个条件任一成立就发：
//   - 事务数攒满（合并收益已经拿够）
//   - 字节数攒满（单个大事务也能及时发走）
//   - 从第一个事务入队起已超过 linger（低峰期不能无限等）
func (s *Subscriber) shouldFlush() bool {
	s.pendMu.Lock()
	defer s.pendMu.Unlock()
	if len(s.pending) == 0 {
		return false
	}
	cfg := s.cfg
	if len(s.pending) >= cfg.BatchMaxTxns {
		return true
	}
	if s.pendingBytes >= cfg.BatchMaxBytes {
		return true
	}
	if !s.pendingSince.IsZero() &&
		time.Since(s.pendingSince) >= time.Duration(cfg.BatchLingerMS)*time.Millisecond {
		return true
	}
	return false
}

// submitTxn 一个事务已提交：按是否启用合并决定入队或立即推送。
//
// 抽成一个函数是为了让 XIDEvent 与 QueryEvent(COMMIT) 两条路径共用同一份
// 逻辑。两处各写一遍的代价是改一处漏一处。
func (s *Subscriber) submitTxn(curFile string, lastPos int64,
	curOps []Rec, curBytes int, txn *TxnTracker) error {

	batchID := txn.BatchID()

	if !s.cfg.BatchMerge {
		return s.commitTxn(curFile, lastPos, curOps, curBytes, batchID)
	}

	// 大事务不并入合并批，单独走分片推送：合并批把 N 个事务捆成一次请求、
	// 接收端批内串行，混入几千行的大事务会把单批拖到秒级、吞吐掉到
	// 输入的几十分之一，积压无限增长。隔离后走 pushSharded 按字节切片，
	// 原子性不受影响。判断用本事务自己的行数/字节数：批累计到阈值该做
	// 的是 flush，不是把当前事务踢出去。
	if core.IsLargeTxn(len(curOps), curBytes,
		s.cfg.LargeTxnRows, s.cfg.LargeTxnBytes) {

		// 先把已攒的小事务发走，保持位点顺序。
		// 顺序很重要：大事务的位点在后，必须先让小事务落库。
		if len(s.pending) > 0 {
			if err := s.flushPending("大事务前置"); err != nil {
				return err
			}
		}
		Log("大事务 %s 单独分片推送（%d 行，%d 字节）",
			batchID, len(curOps), curBytes)
		return s.commitTxn(curFile, lastPos, curOps, curBytes, batchID)
	}

	item := &TxnItem{
		BatchID: batchID, Ops: curOps,
		CommitFile: curFile, CommitPos: lastPos,
		PlainBytes: curBytes,
	}
	if !s.enqueueTxn(item) {
		// 空事务：没有 ops 可推，只推进位点
		return s.commitTxn(curFile, lastPos, curOps, curBytes, batchID)
	}
	if s.shouldFlush() {
		return s.flushPending("攒满")
	}
	return nil
}

// lingerLoop 定时兑现 linger。主循环阻塞在 binlog 读上，而空闲时刻恰恰最
// 需要 flush——不 flush 最后几个事务会一直躺在队列里，所以必须独立线程。
//
// 检查间隔取阈值的 1/5（下限 5ms）：间隔等于阈值时相位随机，事务在 tick
// 之后 1ms 到达要等接近 2T 才被检查，实测配置 100ms 实际最坏 200ms。
func (s *Subscriber) lingerLoop(stop chan struct{}) {
	linger := time.Duration(s.cfg.BatchLingerMS) * time.Millisecond
	tick := linger / 5
	if tick < 5*time.Millisecond {
		tick = 5 * time.Millisecond
	}
	t := time.NewTicker(tick)
	defer t.Stop()
	for {
		select {
		case <-stop:
			return
		case <-t.C:
			if s.shouldFlush() {
				if err := s.flushPending("linger"); err != nil {
					LogErr("linger 推送失败：%v", err)

					// 确定性失败（数据本身不合法）必须退出，不能原地
					// 重试：tick 间隔几十毫秒会把同一条错误刷满日志、
					// 位点不推进，进程看着「还活着」却比直接退出更难
					// 发现。与主路径一致：4xx 退出交给容器重启 + 人工；
					// setFatal 记下错误再 Stop，保证退出码为 1。
					if isFatalPushError(err) {
						LogErr("linger 推送被确定性拒绝，退出：%v", err)
						// 记下致命错误再 Stop：Stop 只是关 signal，
						// 主循环会把它当成「正常停机」返回 nil（退出码 0），
						// 那样容器重启后看起来像「跑完了」而不是「失败了」。
						s.setFatal(err)
						s.Stop()
						return
					}
					// 可重试错误（网络、5xx）继续下一轮，下一 tick 会重推
				}
			}
		}
	}
}

// flushPending 把待发队列一次性推出去，成功后推进位点。
func (s *Subscriber) flushPending(reason string) error {
	s.flushMu.Lock()
	defer s.flushMu.Unlock()
	s.pendMu.Lock()
	batch := s.pending
	if len(batch) == 0 {
		s.pendMu.Unlock()
		return nil
	}
	s.pending = nil
	s.pendingBytes = 0
	s.pendingSince = time.Time{}
	s.pendMu.Unlock()

	Metrics.Set("cdc_source_pending_txns", nil, 0)

	// 落盘动作在 doBatchMerged / commitTxn / commitDDL 里做：先写盘再落库，
	// 成功后删。这样单事务、大事务、DDL 三条路径都受保护，而不只是合并批。

	var err error
	if s.cfg.BatchMerge && len(batch) > 1 {
		err = s.doBatchMerged(batch, reason)
	} else {
		// 单个事务走单事务接口，与 2.0.x 行为一致
		it := batch[0]
		err = s.commitTxn(it.CommitFile, it.CommitPos, it.Ops,
			it.PlainBytes, it.BatchID)
	}
	if err != nil {
		// 推送失败：整批放回队列头部，位点不推进。不放回的话当前进程会
		// 跳过它们继续读，位点却被后面的批次推过去。
		s.pendMu.Lock()
		s.pending = append(batch, s.pending...)
		s.pendingBytes += sumBytes(batch)
		if s.pendingSince.IsZero() {
			s.pendingSince = time.Now()
		}
		pendingNow := len(s.pending)
		s.pendMu.Unlock()

		// 持续失败满阈值发钉钉，带上位点与待发事务数。
		last := batch[len(batch)-1]
		s.alert.onFailure(err.Error(), last.CommitFile, last.CommitPos, pendingNow)
		return err
	}

	// 推送成功、位点已推进：清掉这批的本地缓存（一次扫过，顺带清掉
	// 历史上删除失败留下的残留）。
	last := batch[len(batch)-1]
	s.spool.RemoveUpTo(last.CommitFile, last.CommitPos)

	// 之前若处于失败状态，发恢复通知。
	s.alert.onSuccess()
	return nil
}

func sumBytes(items []*TxnItem) int {
	n := 0
	for _, it := range items {
		n += it.PlainBytes
	}
	return n
}

// spoolWrite 落库前先把事务写本地缓存。写失败不阻断落库（内存里还在），
// 但必须记日志：持续失败说明磁盘有问题。
func (s *Subscriber) spoolWrite(items []*TxnItem) {
	for _, it := range items {
		if err := s.spool.Write(it); err != nil {
			LogErr("写本地缓存失败（位点 %s:%d）：%v", it.CommitFile, it.CommitPos, err)
		}
	}
}

// doBatchMerged 落库一个合并批次。
func (s *Subscriber) doBatchMerged(batch []*TxnItem, reason string) error {
	last := batch[len(batch)-1]
	Log("落库合并批 %d 个事务（%s），到 %s:%d",
		len(batch), reason, last.CommitFile, last.CommitPos)

	// 先写盘再落库：最坏是多重放一次，幂等能接住；反过来会落在
	// 「已确认」与「未确认」的缝里。
	s.spoolWrite(batch)

	if err := s.applier.PushMerged(batch); err != nil {
		return err
	}
	// 位点是最后一个事务的提交位点
	if err := s.progress.Save(last.CommitFile, last.CommitPos, last.BatchID); err != nil {
		LogErr("保存位点失败：%v", err)
	}
	Metrics.Set("cdc_source_binlog_pos", nil, float64(last.CommitPos))
	CurrentStats.Set("last_pos", fmt.Sprintf("%s:%d", last.CommitFile, last.CommitPos))
	CurrentStats.Inc("batches", int64(len(batch)))
	return nil
}

// commitTxn 落库单个事务。
func (s *Subscriber) commitTxn(curFile string, pos int64,
	ops []Rec, nbytes int, batchID string) error {

	if len(ops) == 0 {
		// 空事务：只推进位点，不落库
		if err := s.progress.Save(curFile, pos, batchID); err != nil {
			LogErr("保存位点失败：%v", err)
		}
		return nil
	}

	// 大事务与单事务路径也要写缓存：目标库长时间不可用时，位点不会推进，
	// 源库 binlog 一旦被清理，没有缓存就只能丢数据。
	s.spoolWrite([]*TxnItem{{
		BatchID: batchID, Ops: ops, CommitFile: curFile,
		CommitPos: pos, PlainBytes: nbytes,
	}})

	large := core.IsLargeTxn(len(ops), nbytes,
		s.cfg.LargeTxnRows, s.cfg.LargeTxnBytes)
	if err := s.applier.PushOne(batchID, ops, curFile, pos, large); err != nil {
		// 单事务路径也要计告警：小流量场景（每分钟几笔）不会走 linger
		// 合并批，全靠这条路径。漏了这里等于小流量时告警失效。
		s.alert.onFailure(err.Error(), curFile, pos, len(ops))
		return err
	}
	s.spool.Remove(curFile, pos)
	if err := s.progress.Save(curFile, pos, batchID); err != nil {
		LogErr("保存位点失败：%v", err)
	}
	Metrics.Set("cdc_source_binlog_pos", nil, float64(pos))
	CurrentStats.Set("last_pos", fmt.Sprintf("%s:%d", curFile, pos))
	CurrentStats.Inc("batches", 1)
	// 成功即报恢复：否则失败状态的计时会一直挂着，下次失败时
	// 「已持续失败」的时长会把中间那段时间也算进去。
	s.alert.onSuccess()
	return nil
}

// commitDDL 落库一条 DDL。
//
// DDL 批次号加 "ddl:" 前缀：事务批次号是 "file:pos"，不加前缀会同位点撞号，
// 目标端的幂等表会把其中一个当重复丢掉。
//
// schema 参数：binlog 里的 DDL 语句不带库名（客户端先 USE 了），目标端直接
// 执行会报 "No database selected"；库名在 QueryEvent.Schema 里，随记录一起
// 传下去，执行前先 USE 一下。
func (s *Subscriber) commitDDL(curFile string, pos int64, q, schema, txnBatchID string) error {
	batchID := DDLBatchID(curFile, pos)
	rec := NewRec("ddl", schema, "", fmt.Sprintf("%s:%d", curFile, pos), nil, nil)
	rec["sql"] = q

	s.spoolWrite([]*TxnItem{{
		BatchID: batchID, Ops: []Rec{rec}, CommitFile: curFile,
		CommitPos: pos, PlainBytes: len(q),
	}})

	if err := s.applier.PushOne(batchID, []Rec{rec}, curFile, pos, false); err != nil {
		return err
	}
	s.spool.Remove(curFile, pos)
	CurrentStats.Inc("ddl", 1)
	Metrics.Inc("cdc_source_ddl_total", nil, 1)
	InvalidateTableCache()
	if err := s.progress.Save(curFile, pos, batchID); err != nil {
		LogErr("保存位点失败：%v", err)
	}
	return nil
}

// DDLBatchPrefix DDL 批次号前缀。
const DDLBatchPrefix = "ddl:"

// DDLBatchID 构造 DDL 批次号。
func DDLBatchID(file string, pos int64) string {
	return fmt.Sprintf("%s%s:%d", DDLBatchPrefix, file, pos)
}

// emitLocal 本地留档（可选）。
func (s *Subscriber) emitLocal(rec Rec) {
	if !s.cfg.LocalWrite {
		return
	}
	// 本地留档只用于排障，不做持久化保证：写失败不影响主链路。
	b, err := core.MarshalCanonical(OrderedRec(rec))
	if err != nil {
		return
	}
	LocalSink(b)
}
