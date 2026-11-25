package applier

// 严格顺序组的边界场景：事故的直接回归 + 不能误伤的对照。
// 与 strict_order_test.go 的分工：那边验证「机制在」（分组会退化、排序会生效），
// 本文件验证「边界对」：什么情况必须串行、什么情况必须仍然并发（否则修一个罕见
// bug 会把整体吞吐打垮）。教训：任何「顺序假设」都必须用测试钉死——失效时是静默写错数据而非报错。

import (
	"runtime"
	"testing"
	"time"
)

// runtimeNumGoroutine 取当前 goroutine 数。
// 抽成函数集中依赖，将来换成更精确的泄漏检测（如 goleak）只改这里。
func runtimeNumGoroutine() int { return runtime.NumGoroutine() }

// TestNoWildcardKeepsConcurrency 没有不可判定事务时，必须保持并发。
// 「修复不能过度」的底线：整批串行的代价是吞吐掉数倍，且变慢后没人知道原因。
func TestNoWildcardKeepsConcurrency(t *testing.T) {
	s := newTestServer()
	s.stubMeta(map[string]*TableMeta{"db.t": metaWithPK("id")})

	var txns []*TxnItem
	for i := 1; i <= 8; i++ {
		txns = append(txns, &TxnItem{
			BatchID:    "b" + string(rune('0'+i)),
			CommitFile: "mysql-bin.000001",
			CommitPos:  int64(i * 100),
			Ops: []Op{{"op": OpUpdate, "schema": "db", "table": "t",
				"row": map[string]any{"id": int64(i)}}},
		})
	}

	groups, err := s.GroupForConcurrency(reqCtx(), txns)
	if err != nil {
		t.Fatalf("分组失败：%v", err)
	}
	if len(groups) != 8 {
		t.Fatalf("8 个不同行的事务应分成 8 组并行执行，实际 %d 组", len(groups))
	}
	for _, g := range groups {
		if g.StrictOrder {
			t.Fatal("没有不可判定事务时不该有 StrictOrder 组（会把并发打没）")
		}
	}
}

// TestSingleWildcardTxnNoOverSerial 只有一个事务的批不需要退化成组。
// 否则单事务批也标 StrictOrder，语义没错但让 strict order 信号失去区分度。
func TestSingleWildcardTxnNoOverSerial(t *testing.T) {
	s := newTestServer()
	s.stubMeta(map[string]*TableMeta{
		"db.np": &TableMeta{ColType: map[string]string{}},
	})

	txns := []*TxnItem{{
		BatchID: "only", CommitFile: "f", CommitPos: 1,
		Ops: []Op{{"op": OpUpdate, "schema": "db", "table": "np",
			"row": map[string]any{"x": 1}}},
	}}

	groups, err := s.GroupForConcurrency(reqCtx(), txns)
	if err != nil {
		t.Fatalf("分组失败：%v", err)
	}
	if len(groups) != 1 {
		t.Fatalf("单事务批应只有 1 组，实际 %d", len(groups))
	}
	if !groups[0].Wildcard {
		t.Error("不可判定事务应标记 Wildcard")
	}
}

// TestSortItemsStableOnEqualPos 位点相同时保持原有顺序。
// 同批分片共享事务位点；用非稳定排序的话顺序不确定，分片内 ops 先后会被打乱。
func TestSortItemsStableOnEqualPos(t *testing.T) {
	items := []*TxnItem{
		{BatchID: "p1", CommitFile: "f", CommitPos: 100},
		{BatchID: "p2", CommitFile: "f", CommitPos: 100},
		{BatchID: "p3", CommitFile: "f", CommitPos: 100},
	}
	sortItemsByPos(items)
	want := []string{"p1", "p2", "p3"}
	for i, w := range want {
		if items[i].BatchID != w {
			t.Fatalf("相同位点应保持原序：want %v, got %v", want, batchIDs(items))
		}
	}
}

// TestSortItemsByFileThenPos 跨文件时先比文件名再比位点。
func TestSortItemsByFileThenPos(t *testing.T) {
	items := []*TxnItem{
		{BatchID: "c", CommitFile: "mysql-bin.000003", CommitPos: 10},
		{BatchID: "b", CommitFile: "mysql-bin.000002", CommitPos: 9999},
		{BatchID: "a", CommitFile: "mysql-bin.000001", CommitPos: 5000},
	}
	sortItemsByPos(items)
	want := []string{"a", "b", "c"}
	for i, w := range want {
		if items[i].BatchID != w {
			t.Fatalf("跨文件排序错误：want %v, got %v", want, batchIDs(items))
		}
	}
}

// TestGroupForConcurrencyNoGoroutineLeak 分组不产生后台 goroutine。
// 分组是纯计算 + 元数据查询；起了 goroutine 会有测试结束后仍在跑的隐患。
func TestGroupForConcurrencyNoGoroutineLeak(t *testing.T) {
	s := newTestServer()
	s.stubMeta(map[string]*TableMeta{"db.t": metaWithPK("id")})

	before := runtimeNumGoroutine()
	var txns []*TxnItem
	for i := 1; i <= 16; i++ {
		txns = append(txns, &TxnItem{
			BatchID: "b", CommitFile: "f", CommitPos: int64(i),
			Ops: []Op{{"op": OpUpdate, "schema": "db", "table": "t",
				"row": map[string]any{"id": int64(i)}}},
		})
	}
	if _, err := s.GroupForConcurrency(reqCtx(), txns); err != nil {
		t.Fatalf("分组失败：%v", err)
	}
	// 给调度器一点时间回收
	time.Sleep(20 * time.Millisecond)
	if after := runtimeNumGoroutine(); after > before+2 {
		t.Fatalf("分组不应泄漏 goroutine：before=%d after=%d", before, after)
	}
}
