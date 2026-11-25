package core

// 纯逻辑测试：时间格式、规范 JSON、归一化、分桶 SQL、位点推进、指标渲染。
// 报文加解密与 HTTP 链路已随架构调整移除，相关测试一并删除。

import (
	"encoding/json"
	"strings"
	"testing"
	"time"
)

// TestTimeFormats 时间格式必须是固定的布局，位数不能少。
func TestTimeFormats(t *testing.T) {
	// NowStr 用的是 time.Now()，无法注入。这里只验证格式形状。
	s := NowStr()
	if len(s) != 19 {
		t.Fatalf("NowStr 应是 19 字符的 YYYY-MM-DD HH:MM:SS，实际 %q", s)
	}
	if s[4] != '-' || s[7] != '-' || s[10] != ' ' || s[13] != ':' || s[16] != ':' {
		t.Fatalf("NowStr 格式不对：%q", s)
	}

	iso := NowISO()
	if !strings.Contains(iso, "T") || !strings.HasSuffix(iso, TzSuffix()) {
		t.Fatalf("NowISO 格式不对：%q", iso)
	}
}

// TestTzSuffix 时区后缀跟随时区配置，不能写死 +08:00。
func TestTzSuffix(t *testing.T) {
	old := TzOffset
	defer func() { TzOffset = old }()

	TzOffset = 8
	if got := TzSuffix(); got != "+08:00" {
		t.Fatalf("+8 时应为 +08:00，实际 %q", got)
	}
	TzOffset = 0
	if got := TzSuffix(); got != "+00:00" {
		t.Fatalf("0 时应为 +00:00，实际 %q", got)
	}
	TzOffset = -5
	if got := TzSuffix(); got != "-05:00" {
		t.Fatalf("-5 时应为 -05:00，实际 %q", got)
	}
}

// TestJSONFieldOrder 字段顺序必须保持插入顺序（OrderedMap）。
func TestJSONFieldOrder(t *testing.T) {
	m := NewOrderedMap()
	m.Set("z", 1)
	m.Set("a", 2)
	m.Set("m", 3)

	b, err := MarshalCanonical(m)
	if err != nil {
		t.Fatalf("序列化失败：%v", err)
	}
	if string(b) != `{"z":1,"a":2,"m":3}` {
		t.Fatalf("应保持插入顺序，实际 %s", b)
	}
}

// TestNormalizeValueTypes 归一化映射必须严格按约定执行。
func TestNormalizeValueTypes(t *testing.T) {
	cases := []struct {
		in   any
		want any
	}{
		{nil, nil},
		{"abc", "abc"},
		{true, true},
		{[]byte{0xde, 0xad}, "dead"},
		{float32(1.5), float64(1.5)},
	}
	for _, c := range cases {
		if got := NormalizeValue(c.in); got != c.want {
			t.Errorf("NormalizeValue(%v)=%v，期望 %v", c.in, got, c.want)
		}
	}

	// time.Time 带微秒时按 DATETIME 格式，6 位微秒
	tv := time.Date(2026, 11, 12, 17, 30, 45, 123456000, time.UTC)
	if got := NormalizeValue(tv); got != "2026-11-12 17:30:45.123456" {
		t.Errorf("DATETIME 格式不对：%v", got)
	}
	// 整零点按 DATE 输出（启发式，见函数注释）
	dv := time.Date(2026, 11, 12, 0, 0, 0, 0, time.UTC)
	if got := NormalizeValue(dv); got != "2026-11-12" {
		t.Errorf("DATE 格式不对：%v", got)
	}
}

// TestMySQLTime TIME 列渲染，含负值与超 24 小时。
func TestMySQLTime(t *testing.T) {
	cases := []struct {
		d    time.Duration
		want string
	}{
		{0, "00:00:00.000000"},
		{90 * time.Minute, "01:30:00.000000"},
		{25*time.Hour + 30*time.Minute, "25:30:00.000000"},
		{-90 * time.Minute, "-01:30:00.000000"},
		{time.Hour + 123456*time.Microsecond, "01:00:00.123456"},
		// MySQL TIME 上限 838:59:59
		{838*time.Hour + 59*time.Minute + 59*time.Second, "838:59:59.000000"},
	}
	for _, c := range cases {
		if got := MySQLTime(c.d); got != c.want {
			t.Errorf("MySQLTime(%v)=%q，期望 %q", c.d, got, c.want)
		}
	}
}

// TestSplitOps 分片：顺序不变、每片不超限、空输入至少一片。
func TestSplitOps(t *testing.T) {
	mk := func(id int) any {
		m := NewOrderedMap()
		m.Set("id", id)
		m.Set("pad", strings.Repeat("x", 50))
		return m
	}
	ops := make([]any, 10)
	for i := range ops {
		ops[i] = mk(i)
	}

	parts := SplitOps(ops, 200)
	if len(parts) < 2 {
		t.Fatalf("应切成多片，实际 %d 片", len(parts))
	}
	// 顺序必须保持
	var flat []int
	for _, p := range parts {
		for _, o := range p {
			flat = append(flat, o.(*OrderedMap).values["id"].(int))
		}
	}
	for i := range flat {
		if flat[i] != i {
			t.Fatalf("顺序被打乱：%v", flat)
		}
	}
	// 空输入
	empty := SplitOps(nil, 100)
	if len(empty) != 1 || len(empty[0]) != 0 {
		t.Fatalf("空输入应返回一片空片，实际 %v", empty)
	}
}

// TestIsLargeTxn 边界必须是 >=，不是 >。
func TestIsLargeTxn(t *testing.T) {
	if !IsLargeTxn(5000, 0, 5000, 9999999) {
		t.Fatal("5000 行应判定为大事务（边界含等号）")
	}
	if IsLargeTxn(4999, 0, 5000, 9999999) {
		t.Fatal("4999 行不应判定为大事务")
	}
	if !IsLargeTxn(0, 8388608, 99999, 8388608) {
		t.Fatal("字节数达标也应判定为大事务")
	}
}

// TestQuoteIdent 反引号转义。
func TestQuoteIdent(t *testing.T) {
	if got := QuoteIdent("t_load"); got != "`t_load`" {
		t.Fatalf("普通名字：%q", got)
	}
	if got := QuoteIdent("we`ird"); got != "`we``ird`" {
		t.Fatalf("含反引号应按 MySQL 规则写两次：%q", got)
	}
}

// TestColExpr 各类型的表达式分支。
func TestColExpr(t *testing.T) {
	// 二进制列必须 HEX
	if got := ColExpr("b", "varbinary"); !strings.Contains(got, "HEX(") {
		t.Errorf("varbinary 应走 HEX：%s", got)
	}
	// 时间列必须 DATE_FORMAT，且是单百分号
	got := ColExpr("dt", "datetime")
	if !strings.Contains(got, "DATE_FORMAT(") {
		t.Errorf("datetime 应走 DATE_FORMAT：%s", got)
	}
	if strings.Contains(got, "%%") {
		t.Errorf("不该出现双百分号（格式串会被 MySQL 当字面量）：%s", got)
	}
	// 浮点列先转 DOUBLE
	if got := ColExpr("f", "float"); !strings.Contains(got, "AS DOUBLE") {
		t.Errorf("float 应先 CAST 成 DOUBLE：%s", got)
	}
	// 带精度的类型名要去掉括号部分
	if got := ColExpr("d", "decimal(10,2)"); !strings.Contains(got, "CAST(`d` AS CHAR)") {
		t.Errorf("decimal(10,2) 应归一到 decimal 分支：%s", got)
	}
	// 所有分支都必须套 IFNULL(..., CHAR(0))
	if !strings.Contains(got, "IFNULL(") || !strings.Contains(got, "CHAR(0)") {
		t.Errorf("必须套 IFNULL(...,CHAR(0))：%s", got)
	}
}

// TestBucketSQL 桶 SQL 形状。
func TestBucketSQL(t *testing.T) {
	cols := []Column{{"id", "bigint"}, {"amount", "decimal(10,2)"}}
	sql := BucketSQL("db", "t", cols, "id", true)
	for _, want := range []string{"COUNT(*)", "BIT_XOR(CRC32(", "SUM(CRC32(",
		"`db`.`t`", "`id` > ?", "`id` <= ?"} {
		if !strings.Contains(sql, want) {
			t.Errorf("桶 SQL 缺少 %q：\n%s", want, sql)
		}
	}
	// 不带主键过滤时不该出现 WHERE
	noFilter := BucketSQL("db", "t", cols, "id", false)
	if strings.Contains(noFilter, "WHERE") {
		t.Errorf("with_pk_filter=false 时不该有 WHERE：%s", noFilter)
	}
}

// TestBucketRanges 分桶边界。
func TestBucketRanges(t *testing.T) {
	bs, err := BucketRanges(1, 100, 30, 1000)
	if err != nil {
		t.Fatalf("分桶失败：%v", err)
	}
	if len(bs) != 4 {
		t.Fatalf("1..100 步长 30 应 4 个桶，实际 %d", len(bs))
	}
	// 第一个桶 lo 必须是 minPK-1，保证最小值落进去
	if bs[0].Lo != 0 {
		t.Fatalf("首桶 lo 应为 0，实际 %d", bs[0].Lo)
	}
	// 最后一个桶 hi 必须封到 maxPK
	if bs[len(bs)-1].Hi != 100 {
		t.Fatalf("末桶 hi 应为 100，实际 %d", bs[len(bs)-1].Hi)
	}
	// 区间必须首尾相接、无重叠无缝隙
	for i := 1; i < len(bs); i++ {
		if bs[i].Lo != bs[i-1].Hi {
			t.Fatalf("第 %d 桶与前桶不相接：%d != %d", i, bs[i].Lo, bs[i-1].Hi)
		}
	}
	// 保险丝：桶数超限时自动放大 step
	many, _ := BucketRanges(1, 10000000, 1, 1000)
	if len(many) > 1000 {
		t.Fatalf("桶数应被限制在 1000 以内，实际 %d", len(many))
	}
}

// TestPosAdvance 位点只前进不后退。
func TestPosAdvance(t *testing.T) {
	// 文件更大 → 前进
	if f, p, ok := PosAdvance("f.001", 100, "f.002", 50); !ok || f != "f.002" {
		t.Errorf("跨文件应前进：%s:%d ok=%v", f, p, ok)
	}
	// 同文件位置更大 → 前进
	if _, p, ok := PosAdvance("f.001", 100, "f.001", 200); !ok || p != 200 {
		t.Errorf("同文件应前进：%d ok=%v", p, ok)
	}
	// 同文件位置更小 → 不动（迟到的重放分片不能回退位点）
	if _, p, ok := PosAdvance("f.001", 200, "f.001", 100); ok || p != 200 {
		t.Errorf("回退不该生效：%d ok=%v", p, ok)
	}
	// 空新位点 → 不动
	if _, p, ok := PosAdvance("f.001", 200, "", 0); ok || p != 200 {
		t.Errorf("空位点不该生效：%d ok=%v", p, ok)
	}
}

// TestMetricsRender 指标渲染格式必须与约定一致。
func TestMetricsRender(t *testing.T) {
	m := NewMetrics("test")
	m.Declare("cdc_test_total", TypeCounter, "累计数")
	m.Inc1("cdc_test_total", map[string]string{"op": "c"})
	m.Inc("cdc_test_total", map[string]string{"op": "c"}, 2)
	m.Inc1("cdc_test_total", map[string]string{"op": "u"})

	out := m.Render()
	if !strings.Contains(out, "# HELP cdc_test_total 累计数") {
		t.Errorf("缺 HELP 行：\n%s", out)
	}
	if !strings.Contains(out, "# TYPE cdc_test_total counter") {
		t.Errorf("缺 TYPE 行：\n%s", out)
	}
	if !strings.Contains(out, `cdc_test_total{op="c"} 3`) {
		t.Errorf("计数不对（应 3）：\n%s", out)
	}
	if !strings.Contains(out, `cdc_test_total{op="u"} 1`) {
		t.Errorf("计数不对（应 1）：\n%s", out)
	}
}

// TestMetricsSummaryNoDoubleType summary 家族不能给 _sum/_count 单独写 TYPE。
//
// 写了的话 Prometheus 解析器会报「同一家族出现两种类型」，
// 整个 /metrics 端点抓取失败。
func TestMetricsSummaryNoDoubleType(t *testing.T) {
	m := NewMetrics("test")
	m.Declare("cdc_test_sec", TypeSummary, "耗时")
	m.Observe("cdc_test_sec", nil, 0.5)

	out := m.Render()
	if strings.Count(out, "# TYPE cdc_test_sec") != 1 {
		t.Errorf("summary 只该有一个 TYPE 行：\n%s", out)
	}
	if strings.Contains(out, "# TYPE cdc_test_sec_sum") {
		t.Errorf("不该给 _sum 单独写 TYPE：\n%s", out)
	}
	if !strings.Contains(out, "cdc_test_sec_sum 0.5") {
		t.Errorf("_sum 应为 0.5：\n%s", out)
	}
	if !strings.Contains(out, "cdc_test_sec_count 1") {
		t.Errorf("_count 应为 1：\n%s", out)
	}
}

// TestMetricsUndeclaredIgnored 未登记的指标写入要静默忽略。
func TestMetricsUndeclaredIgnored(t *testing.T) {
	m := NewMetrics("test")
	m.Inc1("typo_metric", nil) // 不该 panic
	out := m.Render()
	if strings.Contains(out, "typo_metric") {
		t.Errorf("未登记的指标不该出现在输出里：\n%s", out)
	}
}

// TestMetricsEmptySeriesZero 声明了但没有样本时应输出 0。
func TestMetricsEmptySeriesZero(t *testing.T) {
	m := NewMetrics("test")
	m.Declare("cdc_empty", TypeGauge, "空指标")
	out := m.Render()
	if !strings.Contains(out, "cdc_empty 0\n") {
		t.Errorf("无样本时应输出 0 占位：\n%s", out)
	}
}

// TestFormatNum 数值格式化：整数不带小数点。
func TestFormatNum(t *testing.T) {
	// 期望值按实际输出取。
	// 注意 1e-7 这类极小值：曾输出 "0"（把微秒级耗时显示成 0 秒），
	// 现在改用 %g 保留有效数字。
	cases := []struct {
		v    float64
		want string
	}{
		{0, "0"},
		{3, "3"},
		{0.5, "0.5"},
		{1.25, "1.25"},
		{1e-7, "1e-07"},
		{1e-6, "1e-06"},
		{0.0001, "0.0001"},
	}
	for _, c := range cases {
		if got := FormatNum(c.v); got != c.want {
			t.Errorf("FormatNum(%v)=%q，期望 %q", c.v, got, c.want)
		}
	}
}

// TestUnmarshalKeepsBigInt 大整型主键不能被 float64 截断。
//
// 9007199254740993 (2^53+1) 用 float64 会变成 ...992，直接用 encoding/json
// 会静默丢精度，导致按主键对比时永远对不上。
func TestUnmarshalKeepsBigInt(t *testing.T) {
	var v any
	if err := UnmarshalCanonical([]byte(`{"id":9007199254740993}`), &v); err != nil {
		t.Fatalf("解析失败：%v", err)
	}
	m := v.(map[string]any)
	num, ok := m["id"].(json.Number)
	if !ok {
		t.Fatalf("应是 json.Number，实际 %T", m["id"])
	}
	if num.String() != "9007199254740993" {
		t.Fatalf("大整型被改动了：%s", num.String())
	}
}
