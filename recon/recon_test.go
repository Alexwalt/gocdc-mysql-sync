package recon

// 对账工具测试。
//
// 重点覆盖三块纯逻辑：差异比较、列定义比对、主键校验。
// 真实取数依赖数据库，属于回归测试范畴。

import (
	"testing"

	core "github.com/alexwalt/gocdc-mysql-sync/common"
)

// TestCompareBucketsIdentical 完全一致时无差异。
func TestCompareBucketsIdentical(t *testing.T) {
	a := []BucketFP{
		{Lo: 0, Hi: 100, N: 10, H: 111, S: 222},
		{Lo: 100, Hi: 200, N: 20, H: 333, S: 444},
	}
	b := []BucketFP{
		{Lo: 0, Hi: 100, N: 10, H: 111, S: 222},
		{Lo: 100, Hi: 200, N: 20, H: 333, S: 444},
	}
	if d := CompareBuckets(a, b); len(d) != 0 {
		t.Fatalf("应无差异，实际 %v", d)
	}
}

// TestCompareBucketsFourKinds 四种差异类型都要能识别。
func TestCompareBucketsFourKinds(t *testing.T) {
	a := []BucketFP{
		{Lo: 0, Hi: 100, N: 10, H: 1, S: 1},  // 目标端整桶为空 -> missing
		{Lo: 100, Hi: 200, N: 0, H: 0, S: 0}, // 源端空、目标端有 -> extra
		{Lo: 200, Hi: 300, N: 5, H: 2, S: 2}, // 行数不同 -> count
		{Lo: 300, Hi: 400, N: 7, H: 3, S: 3}, // 行数同、指纹不同 -> hash
	}
	b := []BucketFP{
		{Lo: 0, Hi: 100, N: 0, H: 0, S: 0},
		{Lo: 100, Hi: 200, N: 4, H: 9, S: 9},
		{Lo: 200, Hi: 300, N: 6, H: 2, S: 2},
		{Lo: 300, Hi: 400, N: 7, H: 4, S: 4},
	}

	d := CompareBuckets(a, b)
	got := map[string]int{}
	for _, x := range d {
		got[x.Kind]++
	}
	for _, want := range []string{"missing", "extra", "count", "hash"} {
		if got[want] != 1 {
			t.Errorf("应识别出 1 个 %s，实际 %d（全部：%v）", want, got[want], got)
		}
	}
}

// TestCompareBucketsEmptyBothSides 两端都空不算差异。
//
// 表里稀疏的主键会切出大量空桶，它们必须被当成一致，
// 否则一份报告几万个「差异桶」，真正的差异全被淹没。
func TestCompareBucketsEmptyBothSides(t *testing.T) {
	a := []BucketFP{{Lo: 0, Hi: 100, N: 0, H: 0, S: 0}}
	b := []BucketFP{{Lo: 0, Hi: 100, N: 0, H: 0, S: 0}}
	if d := CompareBuckets(a, b); len(d) != 0 {
		t.Fatalf("两端都空不该算差异，实际 %v", d)
	}
}

// TestCompareBucketsSumOnlyDiff 只有 SUM 不同也要报（XOR 可能碰撞）。
//
// BIT_XOR 对「两行值互换」不敏感，SUM 能补上；反过来 SUM 相同也可能
// 是不同数据，所以两个都要比。
func TestCompareBucketsSumOnlyDiff(t *testing.T) {
	a := []BucketFP{{Lo: 0, Hi: 10, N: 2, H: 100, S: 200}}
	b := []BucketFP{{Lo: 0, Hi: 10, N: 2, H: 100, S: 201}}
	d := CompareBuckets(a, b)
	if len(d) != 1 || d[0].Kind != "hash" {
		t.Fatalf("SUM 不同应报 hash 差异，实际 %v", d)
	}
}

// TestCompareBucketsXorOnlyDiff 只有 XOR 不同也要报。
func TestCompareBucketsXorOnlyDiff(t *testing.T) {
	a := []BucketFP{{Lo: 0, Hi: 10, N: 2, H: 100, S: 200}}
	b := []BucketFP{{Lo: 0, Hi: 10, N: 2, H: 101, S: 200}}
	d := CompareBuckets(a, b)
	if len(d) != 1 || d[0].Kind != "hash" {
		t.Fatalf("XOR 不同应报 hash 差异，实际 %v", d)
	}
}

// TestCompareBucketsOrder 输出必须按区间排序，便于人工核对。
func TestCompareBucketsOrder(t *testing.T) {
	a := []BucketFP{
		{Lo: 200, Hi: 300, N: 1, H: 1, S: 1},
		{Lo: 0, Hi: 100, N: 1, H: 1, S: 1},
	}
	b := []BucketFP{
		{Lo: 200, Hi: 300, N: 0, H: 0, S: 0},
		{Lo: 0, Hi: 100, N: 0, H: 0, S: 0},
	}
	d := CompareBuckets(a, b)
	if len(d) != 2 {
		t.Fatalf("应有 2 个差异，实际 %d", len(d))
	}
	if d[0].Lo >= d[1].Lo {
		t.Errorf("应按区间升序输出，实际 %v", d)
	}
}

// TestNormColumnType 只抹整型显示宽度，其余保留。
//
// int(11) 与 int 是同一个类型（显示宽度在新版已移除），但 varchar(64)
// 与 varchar(128) 是真实差异，放宽会掩盖问题。
func TestNormColumnType(t *testing.T) {
	cases := []struct{ in, want string }{
		{"int(11)", "int"},
		{"INT(10) unsigned", "int unsigned"},
		{"bigint(20)", "bigint"},
		{"tinyint(1)", "tinyint"},
		{"varchar(64)", "varchar(64)"},
		{"decimal(20,6)", "decimal(20,6)"},
		{"float(10,2)", "float(10,2)"},
		{"datetime", "datetime"},
		{"int(11) unsigned zerofill", "int unsigned zerofill"},
	}
	for _, c := range cases {
		if got := NormColumnType(c.in); got != c.want {
			t.Errorf("NormColumnType(%q)=%q，期望 %q", c.in, got, c.want)
		}
	}
}

// TestNormColumnTypeVarcharNotNormalized varchar 的宽度不能被抹掉。
func TestNormColumnTypeVarcharNotNormalized(t *testing.T) {
	if NormColumnType("varchar(64)") == NormColumnType("varchar(128)") {
		t.Fatal("varchar 的宽度是真实差异，不能被归一化掉")
	}
}

// TestDiffSchemaIdentical 一致时返回空。
func TestDiffSchemaIdentical(t *testing.T) {
	a := []ColumnDef{
		{Name: "id", DataType: "bigint", ColumnType: "bigint"},
		{Name: "v", DataType: "varchar", ColumnType: "varchar(64)"},
	}
	b := []ColumnDef{
		{Name: "id", DataType: "bigint", ColumnType: "bigint(20)"}, // 显示宽度不同
		{Name: "v", DataType: "varchar", ColumnType: "varchar(64)"},
	}
	if d := DiffSchema(a, b); len(d) != 0 {
		t.Fatalf("整型显示宽度差异不该报，实际 %v", d)
	}
}

// TestDiffSchemaMissingColumn 目标端缺列。
func TestDiffSchemaMissingColumn(t *testing.T) {
	a := []ColumnDef{
		{Name: "id", ColumnType: "bigint"},
		{Name: "new_col", ColumnType: "int"},
	}
	b := []ColumnDef{{Name: "id", ColumnType: "bigint"}}
	d := DiffSchema(a, b)
	if len(d) != 1 {
		t.Fatalf("应报 1 条差异，实际 %v", d)
	}
	if !contains(d[0], "缺列") || !contains(d[0], "new_col") {
		t.Errorf("差异描述不对：%s", d[0])
	}
}

// TestDiffSchemaExtraColumn 目标端多列。
func TestDiffSchemaExtraColumn(t *testing.T) {
	a := []ColumnDef{{Name: "id", ColumnType: "bigint"}}
	b := []ColumnDef{
		{Name: "id", ColumnType: "bigint"},
		{Name: "old_col", ColumnType: "int"},
	}
	d := DiffSchema(a, b)
	if len(d) != 1 || !contains(d[0], "多列") {
		t.Fatalf("应报多列差异，实际 %v", d)
	}
}

// TestDiffSchemaOrderMismatch 共有列顺序不同必须报。
//
// 指纹是 CONCAT_WS 按顺序拼的，顺序不同会算出完全不同的 CRC32，
// 表现为整表假差异——而这类问题靠看差异桶根本反推不出来。
func TestDiffSchemaOrderMismatch(t *testing.T) {
	a := []ColumnDef{
		{Name: "id", ColumnType: "bigint"},
		{Name: "a", ColumnType: "int"},
		{Name: "b", ColumnType: "int"},
	}
	b := []ColumnDef{
		{Name: "id", ColumnType: "bigint"},
		{Name: "b", ColumnType: "int"},
		{Name: "a", ColumnType: "int"},
	}
	d := DiffSchema(a, b)
	found := false
	for _, x := range d {
		if contains(x, "顺序") {
			found = true
		}
	}
	if !found {
		t.Fatalf("共有列顺序不同必须报，实际 %v", d)
	}
}

// TestDiffSchemaTypeMismatch 列定义不同要报，且指出两侧的值。
func TestDiffSchemaTypeMismatch(t *testing.T) {
	a := []ColumnDef{{Name: "v", ColumnType: "varchar(64)"}}
	b := []ColumnDef{{Name: "v", ColumnType: "varchar(128)"}}
	d := DiffSchema(a, b)
	if len(d) != 1 {
		t.Fatalf("应报 1 条差异，实际 %v", d)
	}
	if !contains(d[0], "varchar(64)") || !contains(d[0], "varchar(128)") {
		t.Errorf("差异描述应含两侧定义：%s", d[0])
	}
}

// TestIntLike 主键整数判断。
//
// BIGINT UNSIGNED 经 http 接口会转成字符串，所以按字符串判断即可，
// 不要求类型是 int。
func TestIntLike(t *testing.T) {
	cases := []struct {
		in   any
		want bool
	}{
		{int64(1), true},
		{1, true},
		{"123", true},
		{"-45", true},
		{"+7", true},
		{"18446744073709551615", true}, // BIGINT UNSIGNED 上限
		{"abc", false},
		{"12a", false},
		{"", false},
		{"1.5", false},
		{nil, false},
	}
	for _, c := range cases {
		if got := IntLike(c.in); got != c.want {
			t.Errorf("IntLike(%v)=%v，期望 %v", c.in, got, c.want)
		}
	}
}

// TestCheckPKNoColumns 拿不到列清单时不做判断。
//
// http 模式下由接收端自己查，本地不该拦。
func TestCheckPKNoColumns(t *testing.T) {
	if e := CheckPK("id", nil, nil); e != "" {
		t.Fatalf("列清单为空时不该报错，实际 %q", e)
	}
}

// TestCheckPKNoPrimaryKey 无主键表拒绝。
func TestCheckPKNoPrimaryKey(t *testing.T) {
	cols := []core.Column{{Name: "a", Type: "int"}}
	e := CheckPK("a", cols, nil)
	if e == "" || !contains(e, "没有主键") {
		t.Fatalf("应报没有主键，实际 %q", e)
	}
}

// TestCheckPKColumnMissing 指定的列不存在。
func TestCheckPKColumnMissing(t *testing.T) {
	cols := []core.Column{{Name: "id", Type: "bigint"}}
	e := CheckPK("nope", cols, []string{"id"})
	if e == "" || !contains(e, "没有列") {
		t.Fatalf("应报列不存在，实际 %q", e)
	}
}

// TestCheckPKComposite 复合主键拒绝。
func TestCheckPKComposite(t *testing.T) {
	cols := []core.Column{
		{Name: "a", Type: "int"}, {Name: "b", Type: "int"},
	}
	e := CheckPK("a", cols, []string{"a", "b"})
	if e == "" || !contains(e, "复合主键") {
		t.Fatalf("应报复合主键，实际 %q", e)
	}
}

// TestCheckPKNotPrimary 指定的列存在但不是主键——必须拒绝。
//
// 这种情形不会报错、只会错：RowSQL 按这一列 ORDER BY + LIMIT 翻页，
// 列值重复时下一页的 `> after` 会把剩下的同值行整片跳过，
// 对账于是漏报差异。宁可拒绝，也不给一个看起来正常、实际漏行的结果。
func TestCheckPKNotPrimary(t *testing.T) {
	cols := []core.Column{
		{Name: "id", Type: "bigint"}, {Name: "uid", Type: "int"},
	}
	e := CheckPK("uid", cols, []string{"id"})
	if e == "" || !contains(e, "不是主键") {
		t.Fatalf("应报不是主键，实际 %q", e)
	}
	if !contains(e, "漏行") {
		t.Errorf("错误描述应说明后果：%q", e)
	}
}

// TestCheckPKOK 正确的单列整数主键应通过。
func TestCheckPKOK(t *testing.T) {
	cols := []core.Column{{Name: "id", Type: "bigint"}}
	if e := CheckPK("id", cols, []string{"id"}); e != "" {
		t.Fatalf("不该报错，实际 %q", e)
	}
}

// TestSummaryConsistent 一致时的结论文案。
func TestSummaryConsistent(t *testing.T) {
	r := &TableResult{
		Table: "db.t", RowsSrc: 100, RowsDst: 100,
		Buckets: 5, Consistent: true, Seconds: 1.23,
	}
	s := r.Summary()
	if !contains(s, "OK") || !contains(s, "100") {
		t.Errorf("结论文案不对：%s", s)
	}
}

// TestSummaryDiff 有差异时的结论文案要带差异类型统计。
func TestSummaryDiff(t *testing.T) {
	r := &TableResult{
		Table: "db.t", RowsSrc: 100, RowsDst: 98,
		Buckets: 5, DiffBuckets: 2, Consistent: false,
		DiffByKind: map[string]int{"hash": 1, "count": 1},
	}
	s := r.Summary()
	if !contains(s, "DIFF") {
		t.Errorf("应标 DIFF：%s", s)
	}
	if !contains(s, "hash=1") || !contains(s, "count=1") {
		t.Errorf("应含差异类型统计：%s", s)
	}
}

// TestSummaryError 出错时的结论。
func TestSummaryError(t *testing.T) {
	r := &TableResult{Table: "db.t", Error: "表不存在"}
	s := r.Summary()
	if !contains(s, "FAIL") || !contains(s, "表不存在") {
		t.Errorf("结论文案不对：%s", s)
	}
}

func contains(s, sub string) bool {
	return len(s) >= len(sub) && indexOf(s, sub) >= 0
}

func indexOf(s, sub string) int {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return i
		}
	}
	return -1
}
