package main

// cdcctl 的工具函数测试。此包之前零测试；envOr/toFloat/fmtNum/urlEscape/stateLabel
// 都是有分支的解析函数，易错且错了不易发现（如 urlEscape 漏转义时，CLI 用户看不到
// 服务端到底收到了什么）。不测 main()：它是 flag 解析 + switch 分发的组装代码。

import (
	"encoding/json"
	"strings"
	"testing"
)

// TestEnvOr 环境变量读取与默认值。
func TestEnvOr(t *testing.T) {
	const key = "CDCCTL_TEST_ENV_XYZ"

	// 未设置 → 用默认值
	t.Setenv(key, "")
	if got := envOr(key, "fallback"); got != "fallback" {
		t.Errorf("未设置时应返回默认值，实际 %q", got)
	}

	// 设置了 → 用设置的值
	t.Setenv(key, "actual")
	if got := envOr(key, "fallback"); got != "actual" {
		t.Errorf("已设置时应返回实际值，实际 %q", got)
	}

	// 设成空串视为未设置：compose 里 `CDC_CTL_PORT=` 这种写法
	// 是「注释掉」的惯用法，不该被当成"空端口"
	t.Setenv(key, "")
	if got := envOr(key, "fallback"); got != "fallback" {
		t.Errorf("空串应视为未设置，实际 %q", got)
	}
}

// TestToFloat 数值解析，覆盖 json.Number 与原生数值类型。
// --json 输出须保持原始精度（解码用 UseNumber），类型是 json.Number 而非 float64。
func TestToFloat(t *testing.T) {
	cases := []struct {
		in   any
		want float64
		ok   bool
		desc string
	}{
		{json.Number("42"), 42, true, "json.Number 整数"},
		{json.Number("3.14"), 3.14, true, "json.Number 小数"},
		{json.Number("-7"), -7, true, "json.Number 负数"},
		{float64(3.14), 3.14, true, "float64"},
		{float64(0), 0, true, "float64 零"},
		{int(42), 42, true, "int"},
		{int64(-9), -9, true, "int64"},

		// 不支持的类型
		{json.Number("abc"), 0, false, "json.Number 非数字"},
		{"42", 0, false, "字符串不自动转"},
		{nil, 0, false, "nil"},
		{true, 0, false, "bool"},
	}
	for _, c := range cases {
		got, ok := toFloat(c.in)
		if ok != c.ok {
			t.Errorf("%s：toFloat(%v) ok=%v，期望 %v", c.desc, c.in, ok, c.ok)
			continue
		}
		if ok && got != c.want {
			t.Errorf("%s：toFloat(%v) = %v，期望 %v", c.desc, c.in, got, c.want)
		}
	}
}

// TestFmtNum json.Number 原样输出，其它用 fmt.Sprint。
// json.Number 必须走 String() 而非转 float64，否则大整数（如位点 382213184）变成科学计数法。
func TestFmtNum(t *testing.T) {
	cases := []struct {
		in   any
		want string
		desc string
	}{
		// 大位点不能变科学计数法——这是最实际的风险
		{json.Number("382213184"), "382213184", "binlog 位点"},
		{json.Number("3.14"), "3.14", "小数原样"},
		{json.Number("0"), "0", "零"},
		{float64(42), "42", "float64 整数"},
		{"text", "text", "字符串"},
	}
	for _, c := range cases {
		got := fmtNum(c.in)
		if got != c.want {
			t.Errorf("%s：fmtNum(%v) = %q，期望 %q", c.desc, c.in, got, c.want)
		}
	}
}

// TestFmtNumNoScientificNotation 大数字绝不能变成科学计数法。
// 单独锁这一条：运维看到 "3.82e+08" 会怀疑位点坏了。
func TestFmtNumNoScientificNotation(t *testing.T) {
	big := json.Number("382213184")
	got := fmtNum(big)
	if strings.ContainsAny(got, "eE") {
		t.Errorf("大位点不该变科学计数法，实际 %q", got)
	}
}

// TestUrlEscape 百分号编码必须正确。
// 手写编码漏字符时服务端收到的参数不对，CLI 用户看不到服务端收到了什么，极难排查。
func TestUrlEscape(t *testing.T) {
	cases := []struct {
		in   string
		want string
		desc string
	}{
		// 不转义的字符集
		{"abcXYZ012", "abcXYZ012", "字母数字"},
		{"-_.:", "-_.:", "四个安全符号"},
		// binlog 文件名带点，必须不转义
		{"mysql-bin.000046", "mysql-bin.000046", "binlog 文件名"},
		// 必须转义的
		{"a b", "a%20b", "空格"},
		{"a+b", "a%2Bb", "加号（服务端会解码成空格）"},
		{"a&b", "a%26b", "and 符号"},
		{"a=b", "a%3Db", "等号"},
		{"a?b", "a%3Fb", "问号"},
		{"a/b", "a%2Fb", "斜杠"},
		{"a#b", "a%23b", "井号"},
		{"a%b", "a%25b", "百分号自身"},
		// UTF-8 多字节
		{"中", "%E4%B8%AD", "中文"},
	}
	for _, c := range cases {
		got := urlEscape(c.in)
		if got != c.want {
			t.Errorf("%s：urlEscape(%q) = %q，期望 %q", c.desc, c.in, got, c.want)
		}
	}
}

// TestUrlEscapeNoDangerousChars 输出里不能残留会破坏 query 的未编码原始字符。
// % 是编码符号本身必然出现（%26 就含 %），检查前先按 %XX 三元组剥掉。
func TestUrlEscapeNoDangerousChars(t *testing.T) {
	dangerous := "&=?#+ /\\\"'<>"
	got := urlEscape(dangerous)

	// 剥掉合法的 %XX 三元组
	var rest strings.Builder
	for i := 0; i < len(got); i++ {
		if got[i] == '%' && i+2 < len(got) {
			i += 2 // 跳过 XX
			continue
		}
		rest.WriteByte(got[i])
	}
	for _, ch := range dangerous {
		if strings.ContainsRune(rest.String(), ch) {
			t.Errorf("输出里残留了未编码的危险字符 %q：%q", ch, got)
		}
	}
}

// TestStateLabel 状态转可读文案。
func TestStateLabel(t *testing.T) {
	// 三个已知状态都应给出带解释的文案（不只是英文原文）
	for _, code := range []string{"running", "paused", "stopped"} {
		got := stateLabel(code)
		if !strings.HasPrefix(got, code) {
			t.Errorf("stateLabel(%q) 应以原状态码开头，实际 %q", code, got)
		}
		// 应附带中文说明
		if !strings.ContainsAny(got, "正常读取已暂停正在停止") {
			t.Errorf("stateLabel(%q) 应附带中文说明，实际 %q", code, got)
		}
	}

	// 未知状态原样返回，不能空串、不能 panic
	for _, unknown := range []string{"", "weird", "RUNNING"} {
		got := stateLabel(unknown)
		if got != unknown {
			t.Errorf("stateLabel(%q) 应原样返回，实际 %q", unknown, got)
		}
	}
}
