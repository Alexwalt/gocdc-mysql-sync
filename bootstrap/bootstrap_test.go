package bootstrap

import (
	"strings"
	"testing"
)

// TestIsGeneratedExtra 只认 VIRTUAL/STORED；DEFAULT_GENERATED 是普通可写列。
func TestIsGeneratedExtra(t *testing.T) {
	cases := map[string]bool{
		"":                  false,
		"DEFAULT_GENERATED": false,
		"DEFAULT_GENERATED on update CURRENT_TIMESTAMP": false,
		"VIRTUAL GENERATED":                             true,
		"STORED GENERATED":                              true,
		"DEFAULT_GENERATED STORED GENERATED":            true,
	}
	for extra, want := range cases {
		if got := isGeneratedExtra(extra); got != want {
			t.Errorf("isGeneratedExtra(%q)=%v，期望 %v", extra, got, want)
		}
	}
}

// TestPlaceholders 占位符数量与形状必须正确，否则 INSERT 参数个数对不上。
func TestPlaceholders(t *testing.T) {
	got := placeholders(3, 2)
	if got != "(?,?,?),(?,?,?)" {
		t.Fatalf("placeholders(3,2)=%q", got)
	}
	if strings.Count(got, "?") != 6 {
		t.Fatalf("占位符个数应为 6：%q", got)
	}
	if got := placeholders(1, 1); got != "(?)" {
		t.Fatalf("placeholders(1,1)=%q", got)
	}
}

// TestQuoteList 标识符必须逐个加反引号。
func TestQuoteList(t *testing.T) {
	got := quoteList([]string{"id", "we`ird"})
	if got != "`id`,`we``ird`" {
		t.Fatalf("quoteList=%q", got)
	}
}

// TestQualified 库表名必须都加反引号，避免关键字与特殊字符。
func TestQualified(t *testing.T) {
	tbl := &table{DB: "app_db", Name: "t_order"}
	if got := tbl.qualified(); got != "`app_db`.`t_order`" {
		t.Fatalf("qualified=%q", got)
	}
}

// TestValueInt64 位点解析：驱动可能给 int64、[]byte 或 string。
func TestValueInt64(t *testing.T) {
	cases := []struct {
		in   any
		want int64
		ok   bool
	}{
		{int64(120), 120, true},
		{[]byte("120"), 120, true},
		{"120", 120, true},
		{"not-a-number", 0, false},
		{nil, 0, false},
	}
	for _, c := range cases {
		got, ok := valueInt64(c.in)
		if ok != c.ok || (ok && got != c.want) {
			t.Errorf("valueInt64(%v)=(%d,%v)，期望 (%d,%v)", c.in, got, ok, c.want, c.ok)
		}
	}
}

// TestContains 表白名单匹配。
func TestContains(t *testing.T) {
	if !contains([]string{"t_user", "t_order"}, "t_order") {
		t.Error("应命中")
	}
	if contains([]string{"t_user"}, "t_order") {
		t.Error("不该命中")
	}
}
