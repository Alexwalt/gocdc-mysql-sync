package source

// 读/落解耦后的接缝测试：读取侧只写 spool 并推进 read.json；消费者按顺序
// 落库、删文件、推进 progress.json。目标库失败不影响读取侧。

import (
	"context"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

type fakeApplier struct {
	mu     sync.Mutex
	ones   []fakeOne
	merged [][]*TxnItem
	hook   func(reason, file string, pos int64)

	fatalErr error
}

type fakeOne struct {
	BatchID string
	Ops     []Rec
	File    string
	Pos     int64
	Large   bool
}

func (f *fakeApplier) SetRetryHook(fn func(reason, file string, pos int64)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.hook = fn
}

func (f *fakeApplier) Prepare(context.Context) error { return nil }

func (f *fakeApplier) PushOne(batchID string, ops []Rec, curFile string, pos int64, large bool) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.fatalErr != nil {
		return f.fatalErr
	}
	f.ones = append(f.ones, fakeOne{BatchID: batchID, Ops: ops, File: curFile, Pos: pos, Large: large})
	return nil
}

func (f *fakeApplier) PushMerged(batch []*TxnItem) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.fatalErr != nil {
		return f.fatalErr
	}
	f.merged = append(f.merged, batch)
	return nil
}

func (f *fakeApplier) first(t *testing.T) fakeOne {
	t.Helper()
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.ones) == 0 {
		t.Fatal("applier 没有收到任何单事务")
	}
	return f.ones[0]
}

func testConfig(t *testing.T) *Config {
	t.Helper()
	dir := t.TempDir()
	return &Config{
		SRCPassword:   "x",
		TaskID:        "app",
		OutDir:        dir,
		SpoolDir:      filepath.Join(dir, "spool"),
		SpoolKeep:     time.Hour,
		SpoolMaxMB:    0,
		BatchMerge:    true,
		BatchMaxTxns:  64,
		BatchMaxBytes: 2 << 20,
		BatchLingerMS: 10,
		LargeTxnRows:  5000,
		LargeTxnBytes: 8 << 20,
		Heartbeat:     5,
	}
}

// TestReadAdvancesWithoutApply 目标库不可用时，读取侧照常写盘并推进 read.json，
// progress.json 不动。
func TestReadAdvancesWithoutApply(t *testing.T) {
	cfg := testConfig(t)
	ap := &fakeApplier{}
	progress := NewProgress(cfg.OutDir)
	sub := NewSubscriber(cfg, ap, progress)

	ops := []Rec{NewRec("c", "app_db", "t_user", "mysql-bin.000001:100",
		map[string]any{"id": int64(7)}, nil)}
	if err := sub.commitTxn("mysql-bin.000001", 100, ops, 32, "mysql-bin.000001:50"); err != nil {
		t.Fatalf("落盘失败：%v", err)
	}

	if got := ap.firstCallCount(); got != 0 {
		t.Fatalf("读取侧不应直接落库，实际调用 %d 次", got)
	}
	if txns, _ := sub.spool.List(); len(txns) != 1 {
		t.Fatalf("spool 应有 1 个事务，实际 %d", len(txns))
	}
	rd, err := sub.readProgress.Load()
	if err != nil || rd == nil || rd.BinlogPos != 100 {
		t.Fatalf("read.json 应推进到 100：%+v err=%v", rd, err)
	}
	if pd, _ := progress.Load(); pd != nil {
		t.Fatalf("progress.json 不应推进，实际 %+v", pd)
	}
}

func (f *fakeApplier) firstCallCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.ones) + len(f.merged)
}

// TestApplyAvailableSingle 消费者落库单事务、删缓存、推进 progress.json。
func TestApplyAvailableSingle(t *testing.T) {
	cfg := testConfig(t)
	ap := &fakeApplier{}
	progress := NewProgress(cfg.OutDir)
	sub := NewSubscriber(cfg, ap, progress)

	ops := []Rec{NewRec("c", "app_db", "t_user", "f:100", map[string]any{"id": int64(7)}, nil)}
	if err := sub.commitTxn("f", 100, ops, 32, "f:50"); err != nil {
		t.Fatalf("落盘失败：%v", err)
	}
	if err := sub.applyAvailable(); err != nil {
		t.Fatalf("消费失败：%v", err)
	}

	got := ap.first(t)
	if got.BatchID != "f:50" || got.File != "f" || got.Pos != 100 {
		t.Errorf("批次信息不对：%+v", got)
	}
	if txns, _ := sub.spool.List(); len(txns) != 0 {
		t.Errorf("落库后 spool 应为空，实际 %d", len(txns))
	}
	pd, _ := progress.Load()
	if pd == nil || pd.BinlogPos != 100 {
		t.Errorf("progress.json 应推进到 100：%+v", pd)
	}
}

// TestApplyAvailableMerged 连续事务合并成批，且按位点顺序。
func TestApplyAvailableMerged(t *testing.T) {
	cfg := testConfig(t)
	ap := &fakeApplier{}
	sub := NewSubscriber(cfg, ap, NewProgress(cfg.OutDir))

	for _, pos := range []int64{200, 100} {
		it := &TxnItem{BatchID: "f:" + itoa(pos),
			Ops:        []Rec{{"op": "c", "schema": "app_db", "table": "t1", "pos": "f:" + itoa(pos)}},
			CommitFile: "f", CommitPos: pos, PlainBytes: 8}
		if err := sub.spool.Write(it); err != nil {
			t.Fatalf("写缓存失败：%v", err)
		}
	}
	if err := sub.applyAvailable(); err != nil {
		t.Fatalf("消费失败：%v", err)
	}

	ap.mu.Lock()
	defer ap.mu.Unlock()
	if len(ap.merged) != 1 || len(ap.merged[0]) != 2 {
		t.Fatalf("应合并成 1 批 2 个事务，实际 %+v", ap.merged)
	}
	if ap.merged[0][0].CommitPos != 100 || ap.merged[0][1].CommitPos != 200 {
		t.Errorf("合并批顺序不对：%d,%d", ap.merged[0][0].CommitPos, ap.merged[0][1].CommitPos)
	}
}

// TestDDLSpoolsThenApplies DDL 带 ddl: 前缀，单独落库并携带库名。
func TestDDLSpoolsThenApplies(t *testing.T) {
	cfg := testConfig(t)
	ap := &fakeApplier{}
	sub := NewSubscriber(cfg, ap, NewProgress(cfg.OutDir))

	sqlText := "ALTER TABLE t_user ADD COLUMN note VARCHAR(64)"
	if err := sub.commitDDL("f", 200, sqlText, "app_db", "f:199"); err != nil {
		t.Fatalf("DDL 落盘失败：%v", err)
	}
	txns, _ := sub.spool.List()
	if len(txns) != 1 || txns[0].BatchID != "ddl:f:200" {
		t.Fatalf("DDL 批次号不对：%+v", txns)
	}
	if err := sub.applyAvailable(); err != nil {
		t.Fatalf("消费失败：%v", err)
	}
	got := ap.first(t)
	if got.BatchID != "ddl:f:200" || len(got.Ops) != 1 ||
		got.Ops[0]["schema"] != "app_db" || got.Ops[0]["sql"] != sqlText {
		t.Errorf("DDL 记录不对：%+v", got)
	}
}

// TestFatalApplyKeepsSpoolAndPosition 确定性失败时缓存保留、位点不推进。
func TestFatalApplyKeepsSpoolAndPosition(t *testing.T) {
	cfg := testConfig(t)
	ap := &fakeApplier{fatalErr: &FatalPushError{Code: 409, Detail: "bad_data"}}
	progress := NewProgress(cfg.OutDir)
	sub := NewSubscriber(cfg, ap, progress)

	if err := sub.commitTxn("f", 10, []Rec{{"op": "c", "schema": "app_db", "table": "t1"}}, 5, "f:1"); err != nil {
		t.Fatalf("落盘失败：%v", err)
	}
	err := sub.applyAvailable()
	if err == nil || !isFatalPushError(err) {
		t.Fatalf("应返回 FatalPushError，实际 %v", err)
	}
	if pd, _ := progress.Load(); pd != nil {
		t.Errorf("失败时 progress.json 不应推进：%+v", pd)
	}
	if txns, _ := sub.spool.List(); len(txns) != 1 {
		t.Errorf("失败时缓存应保留，实际 %d", len(txns))
	}
}

// TestRetryHookWired 配了告警时，重试回调必须接到 alertState。
func TestRetryHookWired(t *testing.T) {
	cfg := testConfig(t)
	cfg.AlertWebhook = "https://example.invalid/robot"
	cfg.AlertSecret = "SECtest"
	ap := &fakeApplier{}
	NewSubscriber(cfg, ap, NewProgress(cfg.OutDir))

	ap.mu.Lock()
	defer ap.mu.Unlock()
	if ap.hook == nil {
		t.Fatal("配了告警 webhook 时应注入重试回调")
	}
}

// TestApplyLoopDrainsOnContextCancel 消费者在上下文取消后退出。
func TestApplyLoopDrainsOnContextCancel(t *testing.T) {
	cfg := testConfig(t)
	sub := NewSubscriber(cfg, &fakeApplier{}, NewProgress(cfg.OutDir))
	ctx, cancel := context.WithCancel(context.Background())
	go sub.applyLoop(ctx)
	cancel()
	select {
	case <-sub.consumerDone:
	case <-time.After(2 * time.Second):
		t.Fatal("消费者未退出")
	}
}

func itoa(n int64) string {
	if n == 0 {
		return "0"
	}
	var b [20]byte
	i := len(b)
	for n > 0 {
		i--
		b[i] = byte('0' + n%10)
		n /= 10
	}
	return string(b[i:])
}
