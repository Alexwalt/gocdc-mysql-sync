package source

// 字符类型 vs 二进制类型的 []byte 处理测试，回归 2026-11-16 生产问题：生产 dump
// 全量同步 20 张表对不上，TEXT 列中文被整段写成十六进制文本。根因：go-mysql 对
// VARCHAR/TEXT/BLOB/BIT 全返回 []byte，值本身分不出文本还是二进制，早先一律转 hex。
// 修复：查 information_schema 拿列类型，字符类型按 UTF-8 还原，二进制类型才转 hex。

import (
	"strings"
	"testing"
)

// TestNormalizeForWireTextKeepsUTF8 文本列必须按 UTF-8 还原。
func TestNormalizeForWireTextKeepsUTF8(t *testing.T) {
	cases := []struct {
		name string
		in   []byte
		want string
	}{
		{"中文", []byte("测试门票"), "测试门票"},
		{"纯英文", []byte("hello"), "hello"},
		{"emoji", []byte("测试😀"), "测试😀"},
		{"混合", []byte("abc中文123"), "abc中文123"},
		{"空串", []byte(""), ""},
		{"含单引号", []byte("it's"), "it's"},
		{"HTML", []byte("<p>测试</p>"), "<p>测试</p>"},
	}
	for _, c := range cases {
		got := normalizeForWire(c.in, true)
		if got != c.want {
			t.Errorf("%s: normalizeForWire(%q, true) = %v，期望 %q",
				c.name, c.in, got, c.want)
		}
	}
}

// TestNormalizeForWireBinaryKeepsHex 二进制列必须转 hex（原有行为不能退化）。
func TestNormalizeForWireBinaryKeepsHex(t *testing.T) {
	cases := []struct {
		name string
		in   []byte
		want string
	}{
		{"单字节", []byte{0x01}, "01"},
		{"多字节", []byte{0xAB, 0xCD, 0xEF}, "abcdef"},
		{"全零", []byte{0x00, 0x00}, "0000"},
		{"中文的字节", []byte("测试"), "e6b58be8af95"},
	}
	for _, c := range cases {
		got := normalizeForWire(c.in, false)
		if got != c.want {
			t.Errorf("%s: normalizeForWire(%v, false) = %v，期望 %q",
				c.name, c.in, got, c.want)
		}
	}
}

// TestNormalizeForWireInvalidUTF8 非法 UTF-8 文本用替换字符兜底。
// 源库数据有问题也不能推送失败，用 U+FFFD 兜底保证两端算同一个指纹。
func TestNormalizeForWireInvalidUTF8(t *testing.T) {
	got := normalizeForWire([]byte{0xff, 0xfe, 0x41}, true)
	s, ok := got.(string)
	if !ok {
		t.Fatalf("应返回 string，实际 %T", got)
	}
	if !strings.Contains(s, "A") {
		t.Errorf("有效字节 A 应保留，实际 %q", s)
	}
	if !strings.Contains(s, "\uFFFD") {
		t.Errorf("非法字节应替换成 U+FFFD，实际 %q", s)
	}
}

// TestIsTextColumn 列类型判定。
func TestIsTextColumn(t *testing.T) {
	m := &TableMetaInfo{
		Columns: []string{"a", "b", "c", "d", "e", "f", "g", "h", "i"},
		ColTypes: []string{
			"varchar", "text", "longtext", "bit", "blob", "json", "enum", "int", "varbinary",
		},
	}

	textIdx := map[int]bool{0: true, 1: true, 2: true, 5: true, 6: true}
	for i := 0; i < 9; i++ {
		got := m.IsTextColumn(i)
		if got != textIdx[i] {
			t.Errorf("列 %d（%s）IsTextColumn=%v，期望 %v",
				i, m.ColTypes[i], got, textIdx[i])
		}
	}

	// 越界与 nil 安全
	if m.IsTextColumn(-1) {
		t.Error("负索引应返回 false")
	}
	if m.IsTextColumn(99) {
		t.Error("越界索引应返回 false")
	}
	var nilMeta *TableMetaInfo
	if nilMeta.IsTextColumn(0) {
		t.Error("nil meta 应返回 false")
	}
}

// TestIsTextColumnCaseInsensitive 类型名大小写不敏感。
// MySQL 返回的 DATA_TYPE 是小写，但不该依赖这一点。
func TestIsTextColumnCaseInsensitive(t *testing.T) {
	m := &TableMetaInfo{
		Columns:  []string{"a", "b"},
		ColTypes: []string{"VARCHAR", "TEXT"},
	}
	for i := 0; i < 2; i++ {
		if !m.IsTextColumn(i) {
			t.Errorf("列 %d（%s）大写类型名也应识别为文本", i, m.ColTypes[i])
		}
	}
}

// TestIsTextColumnMissingTypes ColTypes 缺失时退回旧行为（转 hex）。
// 拿不到类型信息时宁可指纹对不上被人发现，也不要静默写坏数据。
func TestIsTextColumnMissingTypes(t *testing.T) {
	m := &TableMetaInfo{Columns: []string{"a", "b"}} // 没有 ColTypes
	for i := 0; i < 2; i++ {
		if m.IsTextColumn(i) {
			t.Errorf("没有类型信息时列 %d 应返回 false", i)
		}
	}
}
