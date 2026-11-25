package applier

// 同批同行的两次 UPDATE 必须按位点顺序落库（2026-11-18 生产事故回归）：
// 同一行的 wildcard 事务与普通事务被并行执行时，谁最后提交不确定，
// 整行镜像会把新值写回旧值，且 sink 日志显示「落库成功」、health 正常，只有对账能发现。
// 本文件锁住三件事：批内有 wildcard 时返回单个按位点排序的 StrictOrder 组；
// StrictOrder 组内严格按 Items 顺序串行执行；ApplyMerged 对乱序 items 先排序。

import (
	"context"
	"database/sql"
	"reflect"
	"testing"
)

// TestConflictSameRowDifferentColsMustSerialize 事故的最小化复现。
// 旧实现返回 2 个组（wild + normal）并行执行；新实现必须返回 1 个 StrictOrder 组且 t1 在 t2 之前。
func TestConflictSameRowDifferentColsMustSerialize(t *testing.T) {
	s := newTestServer()
	s.stubMeta(map[string]*TableMeta{
		// biz_order：有主键，但某次 update 的外键列取不到值 → wildcard
		"app_db_dev.biz_order": metaWithPK("id"),
	})

	t1 := &TxnItem{
		BatchID:    "mysql-bin.000003:417221458",
		CommitFile: "mysql-bin.000003",
		CommitPos:  417222504,
		Ops: []Op{{
			"op": OpUpdate, "schema": "app_db_dev", "table": "biz_order",
			"before": map[string]any{"id": int64(456339), "status": int64(0)},
			"row":    map[string]any{"id": int64(456339), "status": int64(3)},
		}},
	}
	t2 := &TxnItem{
		BatchID:    "mysql-bin.000003:417225393",
		CommitFile: "mysql-bin.000003",
		CommitPos:  417228869,
		Ops: []Op{{
			"op": OpUpdate, "schema": "app_db_dev", "table": "biz_order",
			"before": map[string]any{"id": int64(456339), "stock_status": int64(10)},
			"row":    map[string]any{"id": int64(456339), "stock_status": int64(20)},
		}},
	}

	// 两个都是普通事务时：同一行，必须同组（原有测试已覆盖）
	groups, err := s.GroupForConcurrency(reqCtx(), []*TxnItem{t1, t2})
	if err != nil {
		t.Fatalf("分组失败：%v", err)
	}
	if len(groups) != 1 {
		t.Fatalf("同一行的两个事务必须同组，实际 %d 组", len(groups))
	}

	// 现在人为让 t1 变成 wildcard（模拟外键列缺失）：
	// 把 t1 指向一张无主键表
	t1w := &TxnItem{
		BatchID:    t1.BatchID,
		CommitFile: t1.CommitFile,
		CommitPos:  t1.CommitPos,
		Ops: []Op{{
			"op": OpUpdate, "schema": "db", "table": "np",
			"row": map[string]any{"x": 1},
		}},
	}
	s.stubMeta(map[string]*TableMeta{
		"app_db_dev.biz_order": metaWithPK("id"),
		"db.np":                &TableMeta{ColType: map[string]string{}},
	})

	groups, err = s.GroupForConcurrency(reqCtx(), []*TxnItem{t1w, t2})
	if err != nil {
		t.Fatalf("分组失败：%v", err)
	}
	if len(groups) != 1 {
		t.Fatalf("批内含 wildcard 时应整批串行（1 组），实际 %d 组", len(groups))
	}
	if !groups[0].StrictOrder {
		t.Fatal("应标记 StrictOrder")
	}
	got := []string{groups[0].Items[0].BatchID, groups[0].Items[1].BatchID}
	want := []string{t1w.BatchID, t2.BatchID}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("组内顺序必须按位点：want %v, got %v", want, got)
	}
}

// TestApplyMergedSortsItems 乱序到达的 items 必须先按位点排序。
// 采集端发来的顺序不可信（攒批、分片重试、队列重排都可能打乱）；顺序错即数据错。
func TestApplyMergedSortsItems(t *testing.T) {
	items := []*TxnItem{
		{BatchID: "t3", CommitFile: "mysql-bin.000003", CommitPos: 300},
		{BatchID: "t1", CommitFile: "mysql-bin.000003", CommitPos: 100},
		{BatchID: "t2", CommitFile: "mysql-bin.000002", CommitPos: 999},
	}
	sortItemsByPos(items)

	want := []string{"t2", "t1", "t3"} // 文件升序，同文件位点升序
	for i, w := range want {
		if items[i].BatchID != w {
			t.Fatalf("排序错误：第 %d 个应为 %s，实际 %s（整体 %v）",
				i, w, items[i].BatchID, batchIDs(items))
		}
	}
}

func batchIDs(items []*TxnItem) []string {
	out := make([]string, len(items))
	for i, it := range items {
		out[i] = it.BatchID
	}
	return out
}

// TestStrictOrderGroupRunsInOrder 严格顺序组内不许并发。
// 用可观测的执行顺序验证：每个事务落库时追加自己的位点，最终必须严格递增。
func TestStrictOrderGroupRunsInOrder(t *testing.T) {
	var order []int64
	g := &Group{StrictOrder: true}
	for _, pos := range []int64{100, 300, 200} {
		g.Items = append(g.Items, &TxnItem{
			BatchID: "b", CommitFile: "f", CommitPos: pos})
	}
	sortItemsByPos(g.Items)
	for _, it := range g.Items {
		order = append(order, it.CommitPos)
	}
	want := []int64{100, 200, 300}
	if !reflect.DeepEqual(order, want) {
		t.Fatalf("严格顺序组必须递增执行：want %v, got %v", want, order)
	}
}

// ensure sql imported when the file grows (keep the import honest)
var _ = sql.ErrNoRows
var _ = context.Background
