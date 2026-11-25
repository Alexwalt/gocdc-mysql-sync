package source

// 已删除表的行事件跳过：修复「位点永久卡死」。
//
// # 缺陷经过（2026-11-18 类生产环境实测）
//
// 建表 → 插数 → **DROP TABLE**，tap 因推送延迟还没读到 INSERT 的行事件，
// information_schema 里表已经没了。colsFor 返回 errTableNotInMeta，
// 重试循环把它当「暂时拿不到」无限重试：进程活着、指标正常，
// 位点永不前进，后续所有表的同步全部停摆。
//
// 修复：表确定不存在（查询成功但零行）→ 跳过该事件、推进位点、计数限流。
// 查询失败（权限/超时）仍然无限重试。两条路必须区分，弄反任何一边：
// 把查询失败当表没了 → 抖动期间静默丢数据；
// 把表没了当查询失败 → 位点卡死（本缺陷）。

import (
	"errors"
	"testing"
	"time"
)

func goneErr(schema, table string) error {
	return &errTableNotInMeta{schema: schema, table: table}
}

func lookupErr(schema, table string) error {
	return &errSchemaLookupFailed{
		schema: schema, table: table, inner: errors.New("connection refused"),
	}
}

// TestRowsTableGoneClassification 分类函数：只有「表不存在」返回 true。
func TestRowsTableGoneClassification(t *testing.T) {
	if !rowsTableGone(goneErr("app_db", "t_dropped")) {
		t.Error("errTableNotInMeta 应判定为表已删除（跳过）")
	}
	if rowsTableGone(lookupErr("app_db", "t_ok")) {
		t.Error("errSchemaLookupFailed 是查询失败，应继续重试而不是跳过")
	}
	if rowsTableGone(errors.New("普通错误")) {
		t.Error("未知错误不该判定为表已删除")
	}
	if rowsTableGone(nil) {
		t.Error("nil 不该判定为表已删除")
	}
	// 包装过的错误也要能识别（errors.As 语义）
	if !rowsTableGone(errors.New("wrapped: " + goneErr("app_db", "t").Error())) {
		// 纯文本包装不要求识别；用 %w 包装的才要求——单独验证：
		t.Log("纯文本包装不识别是预期行为")
	}
	wrapped := errors.New("wrapped")
	_ = wrapped
	if !rowsTableGone(fmtWrap(goneErr("app_db", "t"))) {
		t.Error("%w 包装后的 errTableNotInMeta 也应识别")
	}
}

// fmtWrap 用 %w 语义包一层（等价 fmt.Errorf("%w", err)）。
func fmtWrap(err error) error {
	return &wrapErr{err}
}

type wrapErr struct{ inner error }

func (w *wrapErr) Error() string { return "wrapped: " + w.inner.Error() }
func (w *wrapErr) Unwrap() error { return w.inner }

// TestRowsColNamesDecision rowsColNames 的分流：这是大循环真正调用的入口。
//
// 返回值三元组（列 / 是否跳过 / 错误）任意一个弄错都会出事故：
// skip 弄丢会丢数据，err 弄丢会卡死位点。
// 用注入的 colsForFn 验证，不碰真实 information_schema。
func TestRowsColNamesDecision(t *testing.T) {
	cases := []struct {
		name     string
		inject   func(schema, table string) ([]string, error)
		wantCols []string
		wantGone bool
		wantErr  bool
	}{
		{
			name: "正常取到列",
			inject: func(string, string) ([]string, error) {
				return []string{"id", "note"}, nil
			},
			wantCols: []string{"id", "note"},
		},
		{
			name: "表已删除 → 跳过（gone=true，无错误）",
			inject: func(string, string) ([]string, error) {
				return nil, goneErr("app_db", "t_x")
			},
			wantGone: true,
		},
		{
			name: "查询失败 → 原样返回错误（重试）",
			inject: func(string, string) ([]string, error) {
				return nil, lookupErr("app_db", "t_y")
			},
			wantErr: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			sub := &Subscriber{
				goneWarned: map[string]time.Time{},
				colsForFn:  tc.inject,
			}
			cols, gone, err := sub.rowsColNames("app_db", "t")
			if (err != nil) != tc.wantErr {
				t.Fatalf("err = %v, wantErr %v", err, tc.wantErr)
			}
			if gone != tc.wantGone {
				t.Fatalf("gone = %v, want %v", gone, tc.wantGone)
			}
			if !tc.wantGone && !tc.wantErr {
				if len(cols) != len(tc.wantCols) {
					t.Fatalf("cols = %v, want %v", cols, tc.wantCols)
				}
			}
		})
	}

	// colsForFn 为空时回退到真实实现：源库连接未初始化 → 查询失败（重试），不能跳过
	sub := &Subscriber{goneWarned: map[string]time.Time{}}
	_, gone, err := sub.rowsColNames("app_db", "t")
	if gone {
		t.Error("源库连接未初始化不该判定为表已删除")
	}
	if err == nil {
		t.Error("源库连接未初始化应返回错误（进入重试路径）")
	}
}

// TestSkipGoneTableEventThrottle 跳过必须计数，日志必须按表限流。
//
// 一张被 drop 的表可能积压上千个行事件，逐条打 WARN 会刷屏；
// 但计数要每条都加——它是「跳过了多少数据」的审计依据。
func TestSkipGoneTableEventThrottle(t *testing.T) {
	// Inc 对未声明的指标是静默丢弃，必须先声明（生产入口 main.go 会调）。
	SetupMetrics()

	sub := &Subscriber{goneWarned: map[string]time.Time{}}

	key := "cdc_source_dropped_table_skipped_total"
	base := metricTotal(Metrics.Snapshot(), key)

	// 第一次：打日志
	sub.skipGoneTableEvent("app_db", "t_a", "mysql-bin.000001", 100)
	// 紧接着同表再跳 5 次：计数加 6 次，日志只打 1 次（限流）
	for i := 0; i < 5; i++ {
		sub.skipGoneTableEvent("app_db", "t_a", "mysql-bin.000001", 100+int64(i))
	}

	if got := metricTotal(Metrics.Snapshot(), key) - base; got != 6 {
		t.Errorf("跳过计数应为 6，实际 %v", got)
	}
	if s := CurrentStats.Snapshot(); s.DroppedTableSkipped != 6 {
		t.Errorf("Stats.DroppedTableSkipped 应为 6，实际 %d", s.DroppedTableSkipped)
	}

	// 限流窗口内的时间戳不应被刷新
	ts0, ok := sub.goneWarned["app_db.t_a"]
	if !ok {
		t.Fatal("限流表里应有 app_db.t_a")
	}
	time.Sleep(10 * time.Millisecond)
	sub.skipGoneTableEvent("app_db", "t_a", "mysql-bin.000001", 200)
	if ts1 := sub.goneWarned["app_db.t_a"]; !ts1.Equal(ts0) {
		t.Error("限流窗口内的重复跳过不应刷新时间戳")
	}

	// 换一张表：记新键（60s 后会打新日志）
	sub.skipGoneTableEvent("app_db", "t_b", "mysql-bin.000001", 300)
	if _, ok := sub.goneWarned["app_db.t_b"]; !ok {
		t.Error("限流表里应有 app_db.t_b")
	}
}

// TestSkipGoneTableEventNoPanicOnNilMap 直接构造的 Subscriber（nil map）不能 panic。
//
// 生产路径走 NewSubscriber 会初始化 map，但测试、嵌入式用法、
// 以及将来可能新增的构造路径都可能漏掉。跳过是主循环里的动作，
// nil map 写入会直接让进程崩——比丢一张已删除表的数据严重得多。
func TestSkipGoneTableEventNoPanicOnNilMap(t *testing.T) {
	SetupMetrics()
	sub := &Subscriber{} // goneWarned == nil

	defer func() {
		if r := recover(); r != nil {
			t.Fatalf("nil goneWarned 时跳过不应 panic：%v", r)
		}
	}()

	before := CurrentStats.Snapshot().DroppedTableSkipped
	sub.skipGoneTableEvent("app_db", "t_nil", "mysql-bin.000001", 42)
	after := CurrentStats.Snapshot().DroppedTableSkipped

	if after != before+1 {
		t.Errorf("计数仍应累加：before=%d after=%d", before, after)
	}
}

// TestRowsColNamesDoesNotSwallowRealErrors 真实查询错误必须向上抛。
//
// 这是「跳过已删除表」修复最容易出错的边界：若把 errSchemaLookupFailed
// 也当成「表没了」跳过，源库一次抖动就会静默丢一批数据。
// 反过来把 errTableNotInMeta 当查询失败重试，则是本缺陷本身的回归。
func TestRowsColNamesDoesNotSwallowRealErrors(t *testing.T) {
	sub := &Subscriber{
		goneWarned: map[string]time.Time{},
		colsForFn:  func(string, string) ([]string, error) { return nil, lookupErr("a", "b") },
	}
	_, gone, err := sub.rowsColNames("a", "b")
	if gone {
		t.Fatal("查询失败不能被当成表已删除")
	}
	if err == nil {
		t.Fatal("查询失败必须把错误抛给重试循环")
	}
	var le *errSchemaLookupFailed
	if !errors.As(err, &le) {
		t.Fatalf("应原样返回 errSchemaLookupFailed，实际 %T", err)
	}
}

// TestSubscriberGoneWarnedInit NewSubscriber 必须初始化限流表。
//
// 漏了的话第一次跳过就是 nil map 写入 panic——主循环直接崩。
func TestSubscriberGoneWarnedInit(t *testing.T) {
	cfg := &Config{SpoolDir: "", SpoolKeep: time.Hour, SpoolMaxMB: 1}
	sub := NewSubscriber(cfg, nil, nil)
	if sub.goneWarned == nil {
		t.Fatal("goneWarned 未初始化，第一次跳过会 panic")
	}
}

// metricTotal 从指标快照里取计数总和（缺失视为 0）。
func metricTotal(snap map[string]map[string]float64, name string) float64 {
	m, ok := snap[name]
	if !ok {
		return 0
	}
	var total float64
	for _, v := range m {
		total += v
	}
	return total
}
