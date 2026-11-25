package applier

// bit 列的绑定行为测试，回归 2026-11-16 生产问题：bit(1) 列报 Error 1406
// Data too long——bit 必须给字节，给字符串或数字都报 1406；报文经 UseNumber
// 解码后数字全是 json.Number，BindValue 不匹配任何分支原样返回，驱动按字符串
// 发给 bit(1) 即 1406。修复：目标列是二进制类型时，数字也要转成字节。

import (
	"encoding/json"
	"testing"
)

// TestBindValueBitFromJSONNumber bit 列收到 json.Number 必须转成字节（生产根因）：
// json.Number 是 string 底型但 type switch 不匹配任何 case 而原样返回；此前单测全绿是因手工构造 int64 而真实路径是 json.Number。
func TestBindValueBitFromJSONNumber(t *testing.T) {
	cases := []struct {
		num  json.Number
		want byte
	}{
		{json.Number("0"), 0},
		{json.Number("1"), 1},
		{json.Number("11"), 11},
		{json.Number("255"), 255},
	}
	for _, c := range cases {
		got := BindValue(c.num, "bit")
		b, ok := got.([]byte)
		if !ok {
			t.Errorf("BindValue(json.Number(%q), \"bit\") 返回 %T(%v)，期望 []byte",
				c.num, got, got)
			continue
		}
		if len(b) == 0 {
			t.Errorf("json.Number(%q)：返回空字节串", c.num)
			continue
		}
		if b[len(b)-1] != c.want {
			t.Errorf("json.Number(%q)：最低字节 %#x，期望 %#x", c.num, b[len(b)-1], c.want)
		}
	}
}

// TestBindValueBitFromJSONNumberAllBinaryTypes json.Number 对所有二进制类型都要转换。
func TestBindValueBitFromJSONNumberAllBinaryTypes(t *testing.T) {
	types := []string{"bit", "bit(1)", "binary", "varbinary", "blob", "tinyblob"}
	for _, dt := range types {
		got := BindValue(json.Number("1"), dt)
		if _, ok := got.([]byte); !ok {
			t.Errorf("dataType=%q 时 json.Number 应转成 []byte，实际 %T", dt, got)
		}
	}
}

// TestBindValueJSONNumberNonBinary 非二进制列保持 json.Number 原样。
// varchar 收到 json.Number 应让驱动按数字处理，不能转字节。
func TestBindValueJSONNumberNonBinary(t *testing.T) {
	for _, dt := range []string{"varchar", "int", "bigint", "decimal"} {
		got := BindValue(json.Number("1"), dt)
		if _, ok := got.(json.Number); !ok {
			t.Errorf("dataType=%q 时 json.Number 应原样返回，实际 %T(%v)", dt, got, got)
		}
	}
}

// TestBindValueBitFromNumber bit 列收到数字必须转成字节。
// 生产问题的直接回归：tap 发的就是 int64(1)。
func TestBindValueBitFromNumber(t *testing.T) {
	cases := []struct {
		name string
		val  any
		want byte // 最后一个字节（最低位）
	}{
		{"int64(0)", int64(0), 0},
		{"int64(1)", int64(1), 1},
		{"int(1)", int(1), 1},
		{"uint64(1)", uint64(1), 1},
		{"float64(1)", float64(1), 1},
		{"bool(true)", true, 1},
		{"bool(false)", false, 0},
	}
	for _, c := range cases {
		got := BindValue(c.val, "bit")
		b, ok := got.([]byte)
		if !ok {
			t.Errorf("%s：BindValue 返回 %T(%v)，期望 []byte（否则 MySQL 报 1406）",
				c.name, got, got)
			continue
		}
		if len(b) == 0 {
			t.Errorf("%s：返回空字节串", c.name)
			continue
		}
		if b[len(b)-1] != c.want {
			t.Errorf("%s：最低字节 %#x，期望 %#x", c.name, b[len(b)-1], c.want)
		}
	}
}

// TestBindValueBitFromNumberWithParens 带括号的类型名也要识别。
func TestBindValueBitFromNumberWithParens(t *testing.T) {
	for _, dt := range []string{"bit", "bit(1)", "BIT", "bit(8)", " Bit(64) "} {
		got := BindValue(int64(1), dt)
		if _, ok := got.([]byte); !ok {
			t.Errorf("dataType=%q 时数字应转成 []byte，实际 %T", dt, got)
		}
	}
}

// TestBindValueBitFromHexString 十六进制字符串仍要正确解码（原有行为）。
func TestBindValueBitFromHexString(t *testing.T) {
	cases := []struct {
		hex  string
		want []byte
	}{
		{"00", []byte{0x00}},
		{"01", []byte{0x01}},
		{"ff", []byte{0xff}},
		{"FF", []byte{0xff}},
		{"0001", []byte{0x00, 0x01}},
	}
	for _, c := range cases {
		got := BindValue(c.hex, "bit")
		b, ok := got.([]byte)
		if !ok {
			t.Errorf("BindValue(%q, \"bit\") 返回 %T，期望 []byte", c.hex, got)
			continue
		}
		if len(b) != len(c.want) {
			t.Errorf("BindValue(%q) 长度 %d，期望 %d", c.hex, len(b), len(c.want))
			continue
		}
		for i := range b {
			if b[i] != c.want[i] {
				t.Errorf("BindValue(%q)[%d] = %#x，期望 %#x", c.hex, i, b[i], c.want[i])
			}
		}
	}
}

// TestBindValueBinaryTypesList 所有二进制类型都要走字节转换。
func TestBindValueBinaryTypesList(t *testing.T) {
	types := []string{
		"bit", "binary", "varbinary", "tinyblob", "blob",
		"mediumblob", "longblob",
	}
	for _, dt := range types {
		if _, ok := BindValue(int64(1), dt).([]byte); !ok {
			t.Errorf("dataType=%q 时数字应转成 []byte", dt)
		}
	}
}

// TestBindValueNonBinaryNumberUntouched 非二进制列的整数值保持原样。
// 给 tinyint 转字节会把 1 变 8 字节串，收到会报超范围。
func TestBindValueNonBinaryNumberUntouched(t *testing.T) {
	for _, dt := range []string{"tinyint", "int", "bigint", "varchar", "text"} {
		got := BindValue(int64(1), dt)
		if _, ok := got.(int64); !ok {
			t.Errorf("dataType=%q 时 int64 应原样返回，实际 %T(%v)", dt, got, got)
		}
	}
}

// TestBindValueNonBinaryKeepsString 非二进制类型保持字符串。
func TestBindValueNonBinaryKeepsString(t *testing.T) {
	for _, dt := range []string{"varchar", "varchar(10)", "char", "text", "tinyint", "int"} {
		got := BindValue("01", dt)
		if s, ok := got.(string); !ok || s != "01" {
			t.Errorf("dataType=%q 时应保持字符串 \"01\"，实际 %T(%v)", dt, got, got)
		}
	}
}

// TestBindValueBadHexFallsBack 非法 hex 字符串原样返回，交给数据库报错。
func TestBindValueBadHexFallsBack(t *testing.T) {
	for _, bad := range []string{"xyz", "0", "abc", "0x01"} {
		got := BindValue(bad, "bit")
		if _, ok := got.(string); !ok {
			t.Errorf("非法 hex %q 应原样返回字符串，实际 %T", bad, got)
		}
	}
}

// TestIntToBitBytes 整数转字节：8 字节大端。
func TestIntToBitBytes(t *testing.T) {
	cases := []struct {
		in   int64
		last byte
		desc string
	}{
		{0, 0x00, "零"},
		{1, 0x01, "一"},
		{255, 0xff, "255"},
		{256, 0x00, "256 的低字节是 0"},
	}
	for _, c := range cases {
		b := intToBitBytes(c.in)
		if len(b) != 8 {
			t.Errorf("%s：长度应为 8，实际 %d", c.desc, len(b))
		}
		if b[len(b)-1] != c.last {
			t.Errorf("%s：最低字节 %#x，期望 %#x", c.desc, b[len(b)-1], c.last)
		}
	}
	// 256 = 0x0100，倒数第二字节应该是 1
	b := intToBitBytes(256)
	if b[6] != 0x01 {
		t.Errorf("256 的倒数第二字节应为 0x01，实际 %#x", b[6])
	}
}

// TestNormalizeTypeName 类型名归一。
func TestNormalizeTypeName(t *testing.T) {
	cases := map[string]string{
		"bit":           "bit",
		"bit(1)":        "bit",
		" BIT(64) ":     "bit",
		"varchar(50)":   "varchar",
		"int":           "int",
		"decimal(14,4)": "decimal",
	}
	for in, want := range cases {
		if got := normalizeTypeName(in); got != want {
			t.Errorf("normalizeTypeName(%q) = %q，期望 %q", in, got, want)
		}
	}
}
