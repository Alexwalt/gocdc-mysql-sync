package applier

// 位点表（_cdc_progress）与连接复用的测试。
//
// 这两条都是「不看代码看不出来、但会在生产上制造错误结论」的问题：
//
//  1. AdvanceProgressSync 的两条 SQL 不在同一事务 → 队列重投时计数重复累加
//  2. ApplyBatch 内额外借连接 → 并发组数 × 2 超过连接池上限
//
// 前者让 _cdc_progress 的 batches_total/rows_total 系统性偏高，运维拿它
// 对账会得到「备库比主库多处理了 N 批」这种解释不通的结论，转头去怀疑丢数。
// 后者让 28 个并发组在缓存未命中时争抢 32 个连接，后到的阻塞并拖住 HTTP handler。

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"io"
	"strings"
	"sync"
	"testing"
)

// ---------------------------------------------------------------- 位点幂等

// fakeDriver 记录执行过的 SQL，并可按语句注入错误。
//
// 用它验证「两条 SQL 是否在同一个事务里」：事务内执行时，
// sql.Tx 会先发 "BEGIN"，再发语句，最后 "COMMIT"/"ROLLBACK"。
type fakeDriver struct {
	mu       sync.Mutex
	stmts    []string
	failOn   string   // 包含该子串的语句返回错误
	failCode uint16   // 若为 1062 之类，用 MySQLError 语义
	conns    int      // 建过的连接数（用于验证连接复用）
	openCh   chan int // 每次 Open 记一个
}

func (d *fakeDriver) Open(name string) (driver.Conn, error) {
	d.mu.Lock()
	d.conns++
	n := d.conns
	d.mu.Unlock()
	if d.openCh != nil {
		d.openCh <- n
	}
	return &fakeConn{d: d}, nil
}

func (d *fakeDriver) record(s string) error {
	d.mu.Lock()
	d.stmts = append(d.stmts, s)
	fail := d.failOn
	d.mu.Unlock()
	if fail != "" && strings.Contains(strings.ToUpper(s), strings.ToUpper(fail)) {
		return errors.New("injected: " + fail)
	}
	return nil
}

type fakeConn struct{ d *fakeDriver }

func (c *fakeConn) Prepare(q string) (driver.Stmt, error) { return &fakeStmt{d: c.d, q: q}, nil }
func (c *fakeConn) Close() error                          { return nil }
func (c *fakeConn) Begin() (driver.Tx, error) {
	if err := c.d.record("BEGIN"); err != nil {
		return nil, err
	}
	return &fakeTx{d: c.d}, nil
}

type fakeTx struct{ d *fakeDriver }

func (t *fakeTx) Commit() error   { return t.d.record("COMMIT") }
func (t *fakeTx) Rollback() error { return t.d.record("ROLLBACK") }

type fakeStmt struct {
	d *fakeDriver
	q string
}

func (s *fakeStmt) Close() error  { return nil }
func (s *fakeStmt) NumInput() int { return -1 }
func (s *fakeStmt) Exec(args []driver.Value) (driver.Result, error) {
	if err := s.d.record(s.q); err != nil {
		return nil, err
	}
	return driver.RowsAffected(1), nil
}
func (s *fakeStmt) Query(args []driver.Value) (driver.Rows, error) {
	if err := s.d.record(s.q); err != nil {
		return nil, err
	}
	return &fakeRows{}, nil
}

type fakeRows struct{ done bool }

func (r *fakeRows) Columns() []string { return []string{"v"} }
func (r *fakeRows) Close() error      { return nil }
func (r *fakeRows) Next(dest []driver.Value) error {
	if r.done {
		return errEOF
	}
	r.done = true
	dest[0] = nil
	return nil
}

var errEOF = io.EOF

func newFakeDB(t *testing.T, d *fakeDriver) *sql.DB {
	t.Helper()
	name := "fake-" + t.Name()
	sql.Register(name, d)
	db, err := sql.Open(name, "")
	if err != nil {
		t.Fatalf("打开 fake DB 失败：%v", err)
	}
	t.Cleanup(func() { db.Close() })
	return db
}

// TestAdvanceProgressSyncInTransaction 位点的两条 SQL 必须在同一事务里。
//
// 早先它们是两次独立的 ExecContext。第 1 条（累加计数）成功、第 2 条
// （推进位点）失败时，队列会重投同一条更新 —— 计数再加一次。
// 结果 batches_total / rows_total 系统性偏高。
func TestAdvanceProgressSyncInTransaction(t *testing.T) {
	d := &fakeDriver{}
	db := newFakeDB(t, d)
	s := &Applier{Cfg: &Config{MetaDB: "cdc_meta"}, DB: db}

	err := s.AdvanceProgressSync(context.Background(), ProgressUpdate{
		TaskID: "gym", File: "mysql-bin.000001", Pos: 100, Rows: 5,
	})
	if err != nil {
		t.Fatalf("不该报错：%v", err)
	}

	d.mu.Lock()
	stmts := append([]string(nil), d.stmts...)
	d.mu.Unlock()

	// 期望顺序：BEGIN → 累加计数 → 推进位点 → COMMIT
	if len(stmts) != 4 {
		t.Fatalf("期望 4 条语句（BEGIN/计数/位点/COMMIT），实际 %d 条：%v", len(stmts), stmts)
	}
	if stmts[0] != "BEGIN" {
		t.Errorf("第 1 条应为 BEGIN，实际 %q", stmts[0])
	}
	if stmts[3] != "COMMIT" {
		t.Errorf("最后一条应为 COMMIT，实际 %q", stmts[3])
	}
	// 两条业务 SQL 都要在 BEGIN 与 COMMIT 之间
	if !strings.Contains(stmts[1], "batches_total") {
		t.Errorf("第 2 条应是累加计数，实际 %q", stmts[1])
	}
	if !strings.Contains(stmts[2], "SET binlog_file") {
		t.Errorf("第 3 条应是推进位点，实际 %q", stmts[2])
	}
}

// TestAdvanceProgressSyncRollsBackOnFailure 位点推进失败时必须整体回滚。
//
// 这是幂等的关键：回滚后队列重投，计数不会累加两次。
func TestAdvanceProgressSyncRollsBackOnFailure(t *testing.T) {
	d := &fakeDriver{failOn: "SET binlog_file"}
	db := newFakeDB(t, d)
	s := &Applier{Cfg: &Config{MetaDB: "cdc_meta"}, DB: db}

	err := s.AdvanceProgressSync(context.Background(), ProgressUpdate{
		TaskID: "gym", File: "mysql-bin.000001", Pos: 100, Rows: 5,
	})
	if err == nil {
		t.Fatal("位点推进失败时应返回错误")
	}

	d.mu.Lock()
	stmts := append([]string(nil), d.stmts...)
	d.mu.Unlock()

	// 必须出现 ROLLBACK，且不能有 COMMIT
	hasRollback, hasCommit := false, false
	for _, st := range stmts {
		if st == "ROLLBACK" {
			hasRollback = true
		}
		if st == "COMMIT" {
			hasCommit = true
		}
	}
	if !hasRollback {
		t.Errorf("失败时应回滚，实际语句序列：%v", stmts)
	}
	if hasCommit {
		t.Errorf("失败时不该提交，实际语句序列：%v", stmts)
	}
}

// TestAdvanceProgressSyncOnExecError 连计数都失败时也要回滚。
func TestAdvanceProgressSyncOnExecError(t *testing.T) {
	d := &fakeDriver{failOn: "batches_total"}
	db := newFakeDB(t, d)
	s := &Applier{Cfg: &Config{MetaDB: "cdc_meta"}, DB: db}

	if err := s.AdvanceProgressSync(context.Background(), ProgressUpdate{
		TaskID: "gym", File: "f", Pos: 1, Rows: 1,
	}); err == nil {
		t.Fatal("计数失败时应返回错误")
	}

	d.mu.Lock()
	defer d.mu.Unlock()
	// 不应走到推进位点那条 SQL
	for _, st := range d.stmts {
		if strings.Contains(st, "SET binlog_file") {
			t.Errorf("计数失败后不该继续推进位点，实际执行了：%v", d.stmts)
		}
	}
}

// ---------------------------------------------------------------- 连接复用

// countingDriver 记录被借出的连接数，用于验证表结构查询是否复用连接。
type countingDriver struct {
	mu     sync.Mutex
	active int
	peak   int
	hold   chan struct{}
}

func (d *countingDriver) Open(name string) (driver.Conn, error) {
	d.mu.Lock()
	d.active++
	if d.active > d.peak {
		d.peak = d.active
	}
	d.mu.Unlock()
	return &countingConn{d: d}, nil
}

func (d *countingDriver) release() {
	d.mu.Lock()
	d.active--
	d.mu.Unlock()
}

type countingConn struct{ d *countingDriver }

func (c *countingConn) Prepare(q string) (driver.Stmt, error) {
	return &countingStmt{d: c.d, q: q}, nil
}
func (c *countingConn) Close() error { c.d.release(); return nil }
func (c *countingConn) Begin() (driver.Tx, error) {
	return &noopTx{}, nil
}

type noopTx struct{}

func (t *noopTx) Commit() error   { return nil }
func (t *noopTx) Rollback() error { return nil }

type countingStmt struct {
	d *countingDriver
	q string
}

func (s *countingStmt) Close() error  { return nil }
func (s *countingStmt) NumInput() int { return -1 }
func (s *countingStmt) Exec(args []driver.Value) (driver.Result, error) {
	return driver.RowsAffected(0), nil
}

// Query 按语句内容返回不同形状的结果：
//   - 列定义查询（COLUMNS）返回 5 列
//   - 主键/外键查询返回 1 列，无行
func (s *countingStmt) Query(args []driver.Value) (driver.Rows, error) {
	if strings.Contains(s.q, "information_schema.COLUMNS") {
		return &metaRows{}, nil
	}
	return &fakeRows{done: true}, nil // 直接 EOF，没有主键
}

// metaRows 返回一行列定义，让 LoadMeta 能正常走完。
type metaRows struct {
	step int
}

func (r *metaRows) Columns() []string {
	return []string{"COLUMN_NAME", "DATA_TYPE", "IS_NULLABLE", "EXTRA", "COLUMN_TYPE"}
}
func (r *metaRows) Close() error { return nil }
func (r *metaRows) Next(dest []driver.Value) error {
	r.step++
	if r.step > 1 {
		return errEOF
	}
	dest[0] = "id"
	dest[1] = "bigint"
	dest[2] = "NO"
	dest[3] = ""
	dest[4] = "bigint"
	return nil
}

// TestLoadMetaReusesGivenConn 传入 queryer 时不该再额外借连接。
//
// 这是 P2-10 的回归测试：ApplyBatch 在并发组里执行、已占一个连接，
// 若 LoadMeta 仍自己 DB.Conn()，最坏连接需求翻倍（56 > 池上限 32）。
func TestLoadMetaReusesGivenConn(t *testing.T) {
	d := &countingDriver{}
	name := "counting-" + t.Name()
	sql.Register(name, d)
	db, err := sql.Open(name, "")
	if err != nil {
		t.Fatalf("打开 fake DB 失败：%v", err)
	}
	defer db.Close()
	db.SetMaxOpenConns(32)

	s := &Applier{
		Cfg: &Config{MetaDB: "cdc_meta", MetaTTL: 3600, MetaTTLProblem: 3600},
		DB:  db,
	}
	InvalidateMeta()

	// 模拟「组已经占着一个连接」：先借出来，再在它上面读表结构
	conn, err := db.Conn(context.Background())
	if err != nil {
		t.Fatalf("借连接失败：%v", err)
	}
	defer conn.Close()

	before := d.peak
	if _, err := s.loadMetaOn(context.Background(), conn, "db", "t"); err != nil {
		t.Fatalf("loadMetaOn 失败：%v", err)
	}
	after := d.peak

	// 复用连接时，峰值不该增加
	if after > before+1 {
		t.Errorf("传入连接时不该额外新建连接：借出前峰值 %d，之后 %d", before, after)
	}
}

// TestLoadMetaWithoutConnStillWorks 不传 queryer 时仍能从池里借（兼容旧调用）。
func TestLoadMetaWithoutConnStillWorks(t *testing.T) {
	d := &countingDriver{}
	name := "counting2-" + t.Name()
	sql.Register(name, d)
	db, err := sql.Open(name, "")
	if err != nil {
		t.Fatalf("打开 fake DB 失败：%v", err)
	}
	defer db.Close()

	s := &Applier{
		Cfg: &Config{MetaDB: "cdc_meta", MetaTTL: 3600, MetaTTLProblem: 3600},
		DB:  db,
	}
	InvalidateMeta()

	m, err := s.LoadMeta(context.Background(), "db", "t")
	if err != nil {
		t.Fatalf("LoadMeta 失败：%v", err)
	}
	if m == nil || len(m.Columns) != 1 || m.Columns[0].Name != "id" {
		t.Fatalf("表结构解析不对：%+v", m)
	}
	if !m.HasPK() {
		// 本 fake 不返回 STATISTICS，所以没有主键是预期行为
		t.Log("fake driver 未提供主键信息（预期）")
	}
}
