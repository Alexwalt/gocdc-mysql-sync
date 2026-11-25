package source

// binlog 值 → 报文 → 对端还原 的端到端数据流测试。
//
// # 为什么要单独写这一组（2026-11-16 的教训）
//
// 前两个生产问题（bit 列 1406、中文变 hex）有个共同特征：
// **单测全绿，端到端却是错的。**
//
//   - bit 问题：单测里手工构造 int64(1)，真实链路是 json.Number("1")，
//     类型 switch 走不到，修了两次才对
//   - 中文问题：单测里只测了数字和英文，从没测过中文，
//     而真实数据 639 个字符类型列全部受影响
//
// 根因是**测试数据的类型/内容与真实链路不一致**。这一组专门锁住
// 「值经过完整报文往返后语义不变」。

import (
	"bytes"
	"encoding/json"
	"testing"
)

// TestWireRoundTripRealistic 模拟真实的「binlog 值 → 报文 → 对端还原」。
//
// 报文经 JSON 编解码后，数字会变成 json.Number（因为用 UseNumber）。
// 这里验证各种列类型走完整链路后语义不变。
func TestWireRoundTripRealistic(t *testing.T) {
	cases := []struct {
		name    string
		colType string // information_schema.DATA_TYPE
		raw     any    // go-mysql 给出的原始值
		want    any    // 期望还原出的值
	}{
		{
			name:    "bit 列 binlog 原始形态",
			colType: "bit",
			raw:     []byte{0x01},
			want:    "01",
		},
		{
			name:    "varchar 中文",
			colType: "varchar",
			raw:     []byte("测试门票"),
			want:    "测试门票",
		},
		{
			name:    "text 含 emoji",
			colType: "text",
			raw:     []byte("测试😀"),
			want:    "测试😀",
		},
		{
			name:    "大整数超 2^53",
			colType: "bigint",
			raw:     int64(9007199254740993),
			want:    int64(9007199254740993),
		},
		{
			name:    "decimal 字符串",
			colType: "decimal",
			raw:     "12345.6789",
			want:    "12345.6789",
		},
		{
			name:    "json 列按 UTF-8 还原",
			colType: "json",
			raw:     []byte(`{"a":10.0,"cn":"中文"}`),
			want:    `{"a":10.0,"cn":"中文"}`,
		},
		{
			name:    "varbinary 密文转 hex",
			colType: "varbinary",
			raw:     []byte{0xde, 0xad, 0xbe, 0xef},
			want:    "deadbeef",
		},
		{
			name:    "blob 二进制转 hex",
			colType: "blob",
			raw:     []byte{0x00, 0xff},
			want:    "00ff",
		},
		{
			name:    "enum 中文值",
			colType: "enum",
			raw:     []byte("启用"),
			want:    "启用",
		},
		{
			name:    "空字符串",
			colType: "varchar",
			raw:     []byte(""),
			want:    "",
		},
		{
			name:    "NULL",
			colType: "varchar",
			raw:     nil,
			want:    nil,
		},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			m := &TableMetaInfo{Columns: []string{"c"}, ColTypes: []string{c.colType}}
			wire := normalizeForWire(c.raw, m.IsTextColumn(0))

			// 报文编解码：对端用 UseNumber，与真实 sink 一致
			payload, err := json.Marshal(map[string]any{"v": wire})
			if err != nil {
				t.Fatalf("序列化失败：%v", err)
			}
			var decoded map[string]any
			dec := json.NewDecoder(bytes.NewReader(payload))
			dec.UseNumber()
			if err := dec.Decode(&decoded); err != nil {
				t.Fatalf("反序列化失败：%v", err)
			}

			if !sameValue(decoded["v"], c.want) {
				t.Errorf("往返后得 %v（%T），期望 %v（%T）",
					decoded["v"], decoded["v"], c.want, c.want)
			}
		})
	}
}

// TestWireJSONNumberPreservesPrecision 大整数经报文往返不能丢精度。
//
// 对端若不使用 UseNumber，int64 会先变 float64，超过 2^53 就丢精度。
// 这条锁住 sink 侧解码必须用 UseNumber。
func TestWireJSONNumberPreservesPrecision(t *testing.T) {
	const big = int64(9007199254740993) // 2^53 + 1，float64 无法精确表示

	wire := normalizeForWire(big, false)
	payload, err := json.Marshal(map[string]any{"v": wire})
	if err != nil {
		t.Fatalf("序列化失败：%v", err)
	}

	var withNumber map[string]any
	dec := json.NewDecoder(bytes.NewReader(payload))
	dec.UseNumber()
	if err := dec.Decode(&withNumber); err != nil {
		t.Fatalf("UseNumber 解码失败：%v", err)
	}

	num, ok := withNumber["v"].(json.Number)
	if !ok {
		t.Fatalf("UseNumber 解码后应是 json.Number，实际 %T", withNumber["v"])
	}
	back, err := num.Int64()
	if err != nil {
		t.Fatalf("json.Number 转 int64 失败：%v", err)
	}
	if back != big {
		t.Errorf("大整数丢精度：%d → %d", big, back)
	}
}

// TestTextAndBinaryNotInterchangeable 文本与二进制的处理必须互斥。
//
// 这是中文变 hex 那个 bug 的反向断言：同一个字节串，
// 按文本处理得中文、按二进制处理得 hex，两者不能混。
func TestTextAndBinaryNotInterchangeable(t *testing.T) {
	raw := []byte("测试") // e6b58b e8af95

	asText := normalizeForWire(raw, true)
	if asText != "测试" {
		t.Errorf("按文本处理应得「测试」，实际 %v", asText)
	}

	asBinary := normalizeForWire(raw, false)
	if asBinary != "e6b58be8af95" {
		t.Errorf("按二进制处理应得 hex，实际 %v", asBinary)
	}

	if asText == asBinary {
		t.Error("两种处理方式的输出不应相同")
	}
}

// sameValue 比较两个值语义是否相同（处理 int64/json.Number 差异）。
func sameValue(a, b any) bool {
	switch bv := b.(type) {
	case int64:
		switch av := a.(type) {
		case int64:
			return av == bv
		case json.Number:
			n, err := av.Int64()
			return err == nil && n == bv
		case float64:
			return int64(av) == bv
		}
		return false
	case string:
		switch av := a.(type) {
		case string:
			return av == bv
		case json.Number:
			return av.String() == bv
		}
		return false
	case nil:
		return a == nil
	default:
		return a == b
	}
}
