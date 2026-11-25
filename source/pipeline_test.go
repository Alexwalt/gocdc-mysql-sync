package source

// 直连落库接缝测试：订阅器产出的单事务、合并批、DDL 记录必须原样交给
// BatchApplier，位点与本地缓存的推进/清理跟随落库结果。
//
// 旧实现走 HTTP 加密报文，那部分测试随链路一起删除；这里锁住的是新架构下
// 「读 → 落」之间的契约，不依赖数据库。

import (
	"context"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

// fakeApplier 记录收到的批次，可注入失败。
type fakeApplier struct {
	mu     sync.Mutex
	ones   []fakeOne
	merged [][]*TxnItem
	hook   func(reason, file string, pos int64)

	failTimes int
	failErr   error
	fatalErr  error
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

func (f *fakeApplier) PushOne(batchID string, ops []Rec, curFile string, pos int64, large bool) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.fatalErr != nil {
		return f.fatalErr
	}
	if f.failTimes > 0 {
		f.failTimes--
		if f.hook != nil {
			f.hook("injected", curFile, pos)
		}
		return f.failErr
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
	if f.failTimes > 0 {
		f.failTimes--
		if f.hook != nil && len(batch) > 0 {
			last := batch[len(batch)-1]
			f.hook("injected", last.CommitFile, last.CommitPos)
		}
		return f.failErr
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

// TestSingleTxnGoesToApplier 单事务原样交出，位点推进，缓存写入后清理。
func TestSingleTxnGoesToApplier(t *testing.T) {
	cfg := testConfig(t)
	ap := &fakeApplier{}
	progress := NewProgress(cfg.OutDir)
	if err := progress.CheckWritable(); err != nil {
		t.Fatalf("位点目录不可写：%v", err)
	}
	sub := NewSubscriber(cfg, ap, progress)

	ops := []Rec{NewRec("c", "app_db", "t_user", "mysql-bin.000001:100",
		map[string]any{"id": int64(7)}, nil)}
	if err := sub.commitTxn("mysql-bin.000001", 100, ops, 32, "mysql-bin.000001:50"); err != nil {
		t.Fatalf("落库失败：%v", err)
	}

	got := ap.first(t)
	if got.BatchID != "mysql-bin.000001:50" || got.File != "mysql-bin.000001" || got.Pos != 100 {
		t.Errorf("批次信息不对：%+v", got)
	}
	if len(got.Ops) != 1 || got.Ops[0]["op"] != "c" || got.Ops[0]["schema"] != "app_db" {
		t.Errorf("记录内容不对：%+v", got.Ops)
	}

	pd, err := progress.Load()
	if err != nil || pd == nil {
		t.Fatalf("位点应已落盘：%v", err)
	}
	if pd.BinlogFile != "mysql-bin.000001" || pd.BinlogPos != 100 {
		t.Errorf("位点不对：%+v", pd)
	}

	// 成功后缓存里不该留这条
	if txns, err := sub.spool.List(); err != nil || len(txns) != 0 {
		t.Errorf("成功后缓存应为空，实际 %d 条，err=%v", len(txns), err)
	}
}

// TestMergedBatchGoesToApplier 合并批整体交出，位点取最后一个事务的提交位点。
func TestMergedBatchGoesToApplier(t *testing.T) {
	cfg := testConfig(t)
	ap := &fakeApplier{}
	progress := NewProgress(cfg.OutDir)
	sub := NewSubscriber(cfg, ap, progress)

	batch := []*TxnItem{
		{BatchID: "f:100", Ops: []Rec{{"op": "c", "schema": "app_db", "table": "t1"}},
			CommitFile: "f", CommitPos: 120, PlainBytes: 10},
		{BatchID: "f:120", Ops: []Rec{{"op": "u", "schema": "app_db", "table": "t1"}},
			CommitFile: "f", CommitPos: 140, PlainBytes: 10},
	}
	if err := sub.doBatchMerged(batch, "test"); err != nil {
		t.Fatalf("合并批落库失败：%v", err)
	}

	ap.mu.Lock()
	if len(ap.merged) != 1 || len(ap.merged[0]) != 2 {
		t.Fatalf("应收到一个含 2 个事务的合并批，实际 %+v", ap.merged)
	}
	ap.mu.Unlock()

	pd, _ := progress.Load()
	if pd == nil || pd.BinlogPos != 140 {
		t.Errorf("位点应推进到 140，实际 %+v", pd)
	}
}

// TestDDLCarriesSchemaAndPrefix DDL 批次号带 ddl: 前缀，并携带库名与语句。
func TestDDLCarriesSchemaAndPrefix(t *testing.T) {
	cfg := testConfig(t)
	ap := &fakeApplier{}
	sub := NewSubscriber(cfg, ap, NewProgress(cfg.OutDir))

	sqlText := "ALTER TABLE t_user ADD COLUMN note VARCHAR(64)"
	if err := sub.commitDDL("mysql-bin.000002", 500, sqlText, "app_db", "mysql-bin.000002:480"); err != nil {
		t.Fatalf("DDL 落库失败：%v", err)
	}

	got := ap.first(t)
	if got.BatchID != "ddl:mysql-bin.000002:500" {
		t.Errorf("DDL 批次号应带 ddl: 前缀，实际 %q", got.BatchID)
	}
	if len(got.Ops) != 1 {
		t.Fatalf("DDL 应只有一条记录，实际 %d", len(got.Ops))
	}
	if got.Ops[0]["op"] != "ddl" || got.Ops[0]["schema"] != "app_db" || got.Ops[0]["sql"] != sqlText {
		t.Errorf("DDL 记录不对：%+v", got.Ops[0])
	}
}

// TestFatalErrorPropagates 确定性失败原样上抛，位点不推进。
func TestFatalErrorPropagates(t *testing.T) {
	cfg := testConfig(t)
	ap := &fakeApplier{fatalErr: &FatalPushError{Code: 409, Detail: "bad_data"}}
	progress := NewProgress(cfg.OutDir)
	sub := NewSubscriber(cfg, ap, progress)

	ops := []Rec{NewRec("c", "app_db", "t1", "f:1", map[string]any{"id": int64(1)}, nil)}
	err := sub.commitTxn("f", 10, ops, 5, "f:1")
	if err == nil {
		t.Fatal("确定性失败应返回错误")
	}
	if !isFatalPushError(err) {
		t.Errorf("应保持 FatalPushError 类型，实际 %T", err)
	}
	if pd, _ := progress.Load(); pd != nil {
		t.Errorf("失败时位点不该推进，实际 %+v", pd)
	}
}

// TestSpoolReplayOrder 重启后按位点顺序补发，补发后清空缓存。
func TestSpoolReplayOrder(t *testing.T) {
	cfg := testConfig(t)
	ap := &fakeApplier{}
	sub := NewSubscriber(cfg, ap, NewProgress(cfg.OutDir))

	for _, pos := range []int64{200, 100} {
		if err := sub.spool.Write(&TxnItem{
			BatchID:    "f:" + itoa(pos),
			Ops:        []Rec{{"op": "c", "schema": "app_db", "table": "t1", "pos": "f:" + itoa(pos)}},
			CommitFile: "f", CommitPos: pos, PlainBytes: 8,
		}); err != nil {
			t.Fatalf("写缓存失败：%v", err)
		}
	}

	if err := sub.replaySpool(context.Background()); err != nil {
		t.Fatalf("补发失败：%v", err)
	}

	ap.mu.Lock()
	defer ap.mu.Unlock()
	if len(ap.ones) != 2 {
		t.Fatalf("应补发 2 个事务，实际 %d", len(ap.ones))
	}
	if ap.ones[0].Pos != 100 || ap.ones[1].Pos != 200 {
		t.Errorf("补发顺序应按位点升序，实际 %d,%d", ap.ones[0].Pos, ap.ones[1].Pos)
	}
	if txns, _ := sub.spool.List(); len(txns) != 0 {
		t.Errorf("补发完成后缓存应为空，实际 %d 条", len(txns))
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
