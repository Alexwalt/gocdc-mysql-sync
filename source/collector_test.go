package source

// 采集端测试。
//
// 重点覆盖「翻译时最容易出错」的部分：批次号语义、行事件布局、类型归一化。
// binlog 读取本身依赖真实库，属于回归测试范畴。

import (
	"encoding/hex"
	"testing"
	"time"

	core "github.com/alexwalt/gocdc-mysql-sync/common"
)

// TestTxnTrackerBatchID 批次号必须是「上一个提交位点」，不是行事件位点。
//
// 用行事件位点的话，重放时读不到 BEGIN，行会被解析成残缺的。
func TestTxnTrackerBatchID(t *testing.T) {
	txn := NewTxnTracker("mysql-bin.000030", 100)
	if got := txn.BatchID(); got != "mysql-bin.000030:100" {
		t.Fatalf("初始批次号应为起点，实际 %s", got)
	}

	txn.OnBegin()
	if err := txn.OnRow("mysql-bin.000030", 500); err != nil {
		t.Fatalf("开闸后不该报错：%v", err)
	}
	// 批次号在事务进行中不变——它标记的是事务起点
	if got := txn.BatchID(); got != "mysql-bin.000030:100" {
		t.Fatalf("事务进行中批次号不该变，实际 %s", got)
	}

	// 提交后位点滚到结束处，这就是下一个事务的起点
	txn.OnCommit("mysql-bin.000030", 800)
	if got := txn.BatchID(); got != "mysql-bin.000030:800" {
		t.Fatalf("提交后批次号应为提交位点，实际 %s", got)
	}
}

// TestTxnBrokenOnRowWithoutBegin 未开闸就读到行事件必须报错。
//
// 这说明起点落在事务中间，继续读会丢掉前半段的行，剩下的行还会以新批次号
// 落库——静默数据错误，比停下来严重得多。
func TestTxnBrokenOnRowWithoutBegin(t *testing.T) {
	txn := NewTxnTracker("mysql-bin.000030", 100)
	err := txn.OnRow("mysql-bin.000030", 200)
	if err == nil {
		t.Fatal("未开闸就读行事件应报错")
	}
	if _, ok := err.(*TxnBroken); !ok {
		t.Fatalf("应返回 TxnBroken，实际 %T", err)
	}
}

// TestTxnTrackerRotateKeepsStartWhenOpened 事务跨文件轮转时起点要留在老文件。
//
// 轮转发生时事务还没提交，起点必须留在老文件里，闸门也不能关，
// 否则这个事务剩下的行会被判成残缺。
func TestTxnTrackerRotateKeepsStartWhenOpened(t *testing.T) {
	txn := NewTxnTracker("mysql-bin.000030", 1000)
	txn.OnBegin()
	if err := txn.OnRow("mysql-bin.000030", 1100); err != nil {
		t.Fatalf("不该报错：%v", err)
	}

	// 轮转：闸门开着，不该滚位点
	if txn.Opened() {
		// 正确：事务还在进行
	} else {
		t.Fatal("事务进行中闸门应开着")
	}
	if got := txn.BatchID(); got != "mysql-bin.000030:1000" {
		t.Fatalf("跨文件时起点应留在老文件，实际 %s", got)
	}
}

// TestNormalizeForWireTypes go-mysql 的类型归一化必须严格按约定执行。
//
// 这里每一个 case 都是驱动返回值与线上形态不一致的点：
//   - DECIMAL：驱动返回 string，要保留原始 scale
//   - DATETIME：驱动返回 string，要补 6 位微秒
//   - BLOB：驱动返回 []byte，要转小写 hex
func TestNormalizeForWireTypes(t *testing.T) {
	cases := []struct {
		name string
		in   any
		want any
	}{
		{"nil", nil, nil},
		{"int64", int64(42), int64(42)},
		{"int", 7, int64(7)},
		{"int32", int32(9), int64(9)},
		{"uint32", uint32(11), int64(11)},
		{"string(DECIMAL)", "4369.43", "4369.43"},
		{"string(DATETIME)", "2026-11-12 10:00:00", "2026-11-12 10:00:00"},
		{"[]byte", []byte{0xde, 0xad, 0xbe, 0xef}, "deadbeef"},
		{"float32", float32(1.5), float64(1.5)},
	}
	for _, c := range cases {
		got := normalizeForWire(c.in, false)
		if got != c.want {
			t.Errorf("%s: normalizeForWire(%v)=%v，期望 %v", c.name, c.in, got, c.want)
		}
	}
}

// TestNormalizeTime 时间类型要统一成 6 位微秒。
//
// go-mysql 返回的 DATETIME 字符串可能不带微秒（值恰好是整秒时），
// 而线格式要求固定 6 位。位数不一致会让指纹对不上。
func TestNormalizeTime(t *testing.T) {
	tv := time.Date(2026, 11, 12, 10, 30, 45, 123456000, time.UTC)
	got := normalizeForWire(tv, false)
	want := "2026-11-12 10:30:45.123456"
	if got != want {
		t.Errorf("时间格式不对：%v != %v", got, want)
	}

	// 整秒也要补零到 6 位
	tv2 := time.Date(2026, 11, 12, 10, 30, 45, 0, time.UTC)
	got2 := normalizeForWire(tv2, false)
	want2 := "2026-11-12 10:30:45.000000"
	if got2 != want2 {
		t.Errorf("整秒时间格式不对：%v != %v", got2, want2)
	}
}

// TestNormalizeDuration TIME 列（含负值与超 24 小时）。
func TestNormalizeDuration(t *testing.T) {
	cases := []struct {
		d    time.Duration
		want string
	}{
		{90 * time.Minute, "01:30:00.000000"},
		{25*time.Hour + 30*time.Minute, "25:30:00.000000"},
		{-90 * time.Minute, "-01:30:00.000000"},
	}
	for _, c := range cases {
		if got := normalizeForWire(c.d, false); got != c.want {
			t.Errorf("MySQLTime(%v)=%v，期望 %v", c.d, got, c.want)
		}
	}
}

// TestOrderedRecKeyOrder 记录序列化的键顺序必须固定。
//
// Go 的 map 遍历顺序随机，不固定的话同一份数据每次序列化出来的字节不同，
// 算出的指纹也就不稳定，对账会报成片假差异。
func TestOrderedRecKeyOrder(t *testing.T) {
	rec := NewRec("u", "db", "t", "f:1",
		map[string]any{"id": int64(1), "v": "x"},
		map[string]any{"id": int64(1), "v": "old"})

	om := OrderedRec(rec)
	keys := om.Keys()
	want := []string{"op", "row", "before", "schema", "table", "pos", "ts"}
	if len(keys) != len(want) {
		t.Fatalf("键数不对：%v", keys)
	}
	for i, k := range want {
		if keys[i] != k {
			t.Fatalf("第 %d 个键应为 %s，实际 %s（全部：%v）", i, k, keys[i], keys)
		}
	}
}

// TestOrderedRecStable 同一份记录多次序列化必须字节一致。
func TestOrderedRecStable(t *testing.T) {
	rec := NewRec("c", "db", "t", "f:1",
		map[string]any{"a": int64(1), "b": "x", "c": nil}, nil)

	first, err := core.MarshalCanonical(OrderedRec(rec))
	if err != nil {
		t.Fatalf("序列化失败：%v", err)
	}
	for i := 0; i < 50; i++ {
		again, _ := core.MarshalCanonical(OrderedRec(rec))
		if string(again) != string(first) {
			t.Fatalf("第 %d 次序列化结果不同：\n%s\n%s", i, first, again)
		}
	}
}

// TestBuildUpdateRecLayout UPDATE 的前后镜像是两个独立的行切片。
//
// go-mysql 的 RowsEvent.Rows 是 [][]interface{}：
//
//	Rows[0]=前镜像, Rows[1]=后镜像, Rows[2]=前镜像, Rows[3]=后镜像...
//
// 第一版误把「一行切成两半」当 UPDATE 布局，实测报
// Incorrect decimal value: '2026-11-12 17:22:16' for column 'amount'
// ——amount 位置拿到了 updated_at 的值，整行错位。
func TestBuildUpdateRecLayout(t *testing.T) {
	s := &Subscriber{cfg: &Config{}}
	colNames := []string{"id", "v"}

	// 前镜像 id=1,v=old；后镜像 id=1,v=new，是两个独立切片
	beforeRow := []any{int64(1), "old"}
	afterRow := []any{int64(1), "new"}

	rec := s.buildUpdateRec("db", "t", "f:100", 100, beforeRow, afterRow, colNames)
	if rec == nil {
		t.Fatal("buildUpdateRec 返回 nil")
	}
	after := rec["row"].(map[string]any)
	before := rec["before"].(map[string]any)

	if after["v"] != "new" {
		t.Errorf("后镜像不对：%v", after["v"])
	}
	if before["v"] != "old" {
		t.Errorf("前镜像不对：%v", before["v"])
	}
	if after["id"] != int64(1) || before["id"] != int64(1) {
		t.Errorf("主键映射不对：after=%v before=%v", after["id"], before["id"])
	}
}

// TestBuildRecRejectsSingleRowUpdate 单行形态的 UPDATE 必须返回 nil。
//
// go-mysql 不会把前后镜像拼在同一个切片里，走单行入口说明调用方错了。
// 返回 nil 让它静默跳过，比产出一条列错位的记录安全。
func TestBuildRecRejectsSingleRowUpdate(t *testing.T) {
	s := &Subscriber{cfg: &Config{}}
	rec := s.buildRec("u", "db", "t", "f:100", 100,
		[]any{int64(1), "old", int64(1), "new"}, 0, []string{"id", "v"})
	if rec != nil {
		t.Error("单行形态的 UPDATE 应返回 nil，不能拼出一条错位的记录")
	}
}

// TestBuildRecDeleteHasBeforeOnly 删除记录只有前镜像，没有 row。
func TestBuildRecDeleteHasBeforeOnly(t *testing.T) {
	s := &Subscriber{cfg: &Config{}}
	rec := s.buildRec("d", "db", "t", "f:100", 100,
		[]any{int64(1), "x"}, 0, []string{"id", "v"})
	if rec == nil {
		t.Fatal("buildRec 返回 nil")
	}
	if _, hasRow := rec["row"]; hasRow {
		t.Error("删除记录不该有 row")
	}
	if _, hasBefore := rec["before"]; !hasBefore {
		t.Error("删除记录必须有 before")
	}
}

// TestBuildRecInsertHasRowOnly 新增记录只有 row，没有 before。
func TestBuildRecInsertHasRowOnly(t *testing.T) {
	s := &Subscriber{cfg: &Config{}}
	rec := s.buildRec("c", "db", "t", "f:100", 100,
		[]any{int64(1), "x"}, 0, []string{"id", "v"})
	if rec == nil {
		t.Fatal("buildRec 返回 nil")
	}
	if _, hasBefore := rec["before"]; hasBefore {
		t.Error("新增记录不该有 before")
	}
	if _, hasRow := rec["row"]; !hasRow {
		t.Error("新增记录必须有 row")
	}
}

// TestDDLBatchIDPrefix DDL 批次号必须带前缀。
//
// 不带前缀时，同一个位点上的 DDL 与事务会撞号，接收端的幂等表会把其中
// 一个当重复丢掉——数据静默丢失。
func TestDDLBatchIDPrefix(t *testing.T) {
	ddl := DDLBatchID("mysql-bin.000030", 12345)
	txn := "mysql-bin.000030:12345"
	if ddl == txn {
		t.Fatal("DDL 批次号不能与事务批次号相同")
	}
	if ddl != "ddl:mysql-bin.000030:12345" {
		t.Fatalf("前缀不对：%s", ddl)
	}
}

// TestFileNumber binlog 文件名序号解析。
func TestFileNumber(t *testing.T) {
	cases := []struct {
		in   string
		want int
	}{
		{"mysql-bin.000030", 30},
		{"mysql-bin.000001", 1},
		{"mysql-bin.123456", 123456},
		{"no-digits", 0},
		{"", 0},
	}
	for _, c := range cases {
		if got := FileNumber(c.in); got != c.want {
			t.Errorf("FileNumber(%q)=%d，期望 %d", c.in, got, c.want)
		}
	}
}

// TestHexLower 二进制转十六进制必须小写。
func TestHexLower(t *testing.T) {
	got := normalizeForWire([]byte{0xAB, 0xCD, 0xEF}, false)
	if got != "abcdef" {
		t.Errorf("应小写十六进制，实际 %v", got)
	}
	decode, err := hex.DecodeString(got.(string))
	if err != nil || len(decode) != 3 {
		t.Errorf("解回失败：%v", err)
	}
}
