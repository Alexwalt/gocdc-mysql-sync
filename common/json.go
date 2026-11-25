package core

// JSON 序列化：输出必须是规范的、与运行环境无关的字节串——对账指纹要求
// 同一份数据在任何环节算出的字节完全相同。encoding/json 默认行为有三处
// 不合适：浮点写成 1e+06 这类科学计数、表示法随数量级切换；< > & 被转义
// 成 \u003c 等，转义与否取决于数据内容；map 键序随机、按键排序输出使字段
// 顺序成为不可控约定。本包按「不排序、用传入顺序」自己实现，并提供
// OrderedMap——凡参与对账指纹的结构必须用它或字段顺序确定的结构体。

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"sort"
	"strconv"
	"unicode/utf8"
)

// OrderedMap 保持插入顺序的 map，序列化时按插入顺序输出键。普通 map 遍历
// 顺序随机，不能用在对账路径上。
type OrderedMap struct {
	keys   []string
	values map[string]any
}

// NewOrderedMap 创建一个空的 OrderedMap。
func NewOrderedMap() *OrderedMap {
	return &OrderedMap{values: make(map[string]any)}
}

// Set 设置键值。已存在的键只更新值不改位置，多次 Set 后序列化结果仍稳定。
func (m *OrderedMap) Set(k string, v any) {
	if m.values == nil {
		m.values = make(map[string]any)
	}
	if _, ok := m.values[k]; !ok {
		m.keys = append(m.keys, k)
	}
	m.values[k] = v
}

// Get 取值。
func (m *OrderedMap) Get(k string) (any, bool) {
	v, ok := m.values[k]
	return v, ok
}

// Len 键数量。
func (m *OrderedMap) Len() int { return len(m.keys) }

// Keys 返回键的副本（按插入顺序）。
func (m *OrderedMap) Keys() []string {
	out := make([]string, len(m.keys))
	copy(out, m.keys)
	return out
}

// ToMap 转成普通 map，丢失顺序信息。只用于不参与指纹的场景。
func (m *OrderedMap) ToMap() map[string]any {
	out := make(map[string]any, len(m.keys))
	for _, k := range m.keys {
		out[k] = m.values[k]
	}
	return out
}

// MarshalCanonical 把对象序列化成紧凑 JSON 字节串。
// 格式约定：分隔符只有 "," 与 ":"、非 ASCII 原样输出（不转 \uXXXX）、键按
// 插入顺序、浮点按最短往返表示；同一份数据多次序列化必须逐字节相同。
// 支持类型：nil / bool / string / 各类整数 / float32/float64 /
// []byte（转 hex 字符串）/ []any / map[string]any / *OrderedMap /
// 实现了 json.Marshaler 的类型。
func MarshalCanonical(obj any) ([]byte, error) {
	var buf bytes.Buffer
	if err := writeValue(&buf, obj); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func writeValue(w *bytes.Buffer, v any) error {
	switch x := v.(type) {
	case nil:
		w.WriteString("null")
	case bool:
		if x {
			w.WriteString("true")
		} else {
			w.WriteString("false")
		}
	case string:
		writeJSONString(w, x)
	case []byte:
		// []byte 正常已被 NormalizeValue 转 hex，走到这说明漏了归一化；补同样
		// 处理避免输出成 base64（Go 默认）或数组，那会让同一份数据算出不同字节。
		writeJSONString(w, hexString(x))
	case int:
		w.WriteString(strconv.FormatInt(int64(x), 10))
	case int8:
		w.WriteString(strconv.FormatInt(int64(x), 10))
	case int16:
		w.WriteString(strconv.FormatInt(int64(x), 10))
	case int32:
		w.WriteString(strconv.FormatInt(int64(x), 10))
	case int64:
		w.WriteString(strconv.FormatInt(x, 10))
	case uint:
		w.WriteString(strconv.FormatUint(uint64(x), 10))
	case uint8:
		w.WriteString(strconv.FormatUint(uint64(x), 10))
	case uint16:
		w.WriteString(strconv.FormatUint(uint64(x), 10))
	case uint32:
		w.WriteString(strconv.FormatUint(uint64(x), 10))
	case uint64:
		w.WriteString(strconv.FormatUint(x, 10))
	case float32:
		writeFloat(w, float64(x), 32)
	case float64:
		writeFloat(w, x, 64)
	case json.Number:
		w.WriteString(x.String())
	case []any:
		w.WriteByte('[')
		for i, e := range x {
			if i > 0 {
				w.WriteByte(',')
			}
			if err := writeValue(w, e); err != nil {
				return err
			}
		}
		w.WriteByte(']')
	case []string:
		w.WriteByte('[')
		for i, e := range x {
			if i > 0 {
				w.WriteByte(',')
			}
			writeJSONString(w, e)
		}
		w.WriteByte(']')
	case *OrderedMap:
		w.WriteByte('{')
		for i, k := range x.keys {
			if i > 0 {
				w.WriteByte(',')
			}
			writeJSONString(w, k)
			w.WriteByte(':')
			if err := writeValue(w, x.values[k]); err != nil {
				return err
			}
		}
		w.WriteByte('}')
	case map[string]any:
		// 普通 map 键序随机，排序输出保证可复现，但顺序与调用方预期无关——
		// 对账路径必须用 OrderedMap，不能用 map。
		keys := make([]string, 0, len(x))
		for k := range x {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		w.WriteByte('{')
		for i, k := range keys {
			if i > 0 {
				w.WriteByte(',')
			}
			writeJSONString(w, k)
			w.WriteByte(':')
			if err := writeValue(w, x[k]); err != nil {
				return err
			}
		}
		w.WriteByte('}')
	case json.Marshaler:
		b, err := x.MarshalJSON()
		if err != nil {
			return err
		}
		w.Write(b)
	default:
		// 兜底交给 encoding/json：走到这说明有类型没被 NormalizeValue 处理，
		// 可能在两端产生差异，只作为最后手段。
		b, err := json.Marshal(v)
		if err != nil {
			return fmt.Errorf("序列化 %T 失败：%w", v, err)
		}
		w.Write(b)
	}
	return nil
}

// writeJSONString 写字符串字面量：只转义双引号、反斜杠与 0x00-0x1F 控制
// 字符，非 ASCII 原样输出。与 encoding/json 的差异：它还转义 < > & 与
// U+2028/U+2029，转义与否取决于数据内容，会让同一份数据在不同环节产生不同字节。
func writeJSONString(w *bytes.Buffer, s string) {
	w.WriteByte('"')
	for _, r := range s {
		switch r {
		case '"':
			w.WriteString(`\"`)
		case '\\':
			w.WriteString(`\\`)
		case '\n':
			w.WriteString(`\n`)
		case '\r':
			w.WriteString(`\r`)
		case '\t':
			w.WriteString(`\t`)
		case '\b':
			w.WriteString(`\b`)
		case '\f':
			w.WriteString(`\f`)
		default:
			if r < 0x20 {
				// 其余控制字符用 \u00XX
				w.WriteString(fmt.Sprintf(`\u%04x`, r))
			} else {
				w.WriteRune(r)
			}
		}
	}
	w.WriteByte('"')
}

// writeFloat 按「最短往返表示」写浮点：0.1 → "0.1"，1e6 → "1000000.0"，
// 1e-7 → "1e-07"；NaN/Inf 输出裸字面量（非标准 JSON，是线格式约定）。
// 不用 strconv 的 'g'：它的科学计数启用阈值（|x|<1e-4 或 >=1e21）与本约定
// （<1e-4 或 >=1e16）不同，同一数值会在不同环节写成不同字节，这里显式判断。
func writeFloat(w *bytes.Buffer, f float64, bits int) {
	// NaN / Inf 输出裸字面量（非标准 JSON，是线格式约定）。
	if math.IsNaN(f) {
		w.WriteString("NaN")
		return
	}
	if math.IsInf(f, 1) {
		w.WriteString("Infinity")
		return
	}
	if math.IsInf(f, -1) {
		w.WriteString("-Infinity")
		return
	}

	abs := math.Abs(f)
	// 判定：1e-4 <= |x| < 1e16 用定点，否则科学计数
	if abs != 0 && (abs < 1e-4 || abs >= 1e16) {
		// 科学计数。指数固定两位，如 1e-07、1e+16
		s := strconv.FormatFloat(f, 'e', -1, bits)
		w.WriteString(fixExp(s))
		return
	}
	s := strconv.FormatFloat(f, 'f', -1, bits)
	// 定点表示必须带小数点，1.0 而不是 1——否则读回来会被当成整型
	if !bytes.ContainsRune([]byte(s), '.') {
		s += ".0"
	}
	w.WriteString(s)
}

// fixExp 把指数规范化成固定两位带符号：Go 有时写 "1e-7"（一位指数），本格式
// 要求 "1e-07"。一个数值只有一种写法，跨环节比对才有意义。
func fixExp(s string) string {
	i := bytes.IndexAny([]byte(s), "eE")
	if i < 0 {
		return s
	}
	mant := s[:i]
	exp := s[i+1:]
	sign := "+"
	if len(exp) > 0 && (exp[0] == '+' || exp[0] == '-') {
		sign = string(exp[0])
		exp = exp[1:]
	}
	for len(exp) < 2 {
		exp = "0" + exp
	}
	return mant + "e" + sign + exp
}

func hexString(b []byte) string {
	const hexdigits = "0123456789abcdef"
	out := make([]byte, len(b)*2)
	for i, c := range b {
		out[i*2] = hexdigits[c>>4]
		out[i*2+1] = hexdigits[c&0x0f]
	}
	return string(out)
}

// UnmarshalCanonical 解析 JSON。UseNumber 保留数字原始文本，避免 float64
// 把超过 2^53 的长整型主键截断（如 9007199254740993）。
func UnmarshalCanonical(data []byte, v any) error {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	if err := dec.Decode(v); err != nil {
		return err
	}
	// 确认没有多余内容，防止「合法 JSON + 垃圾尾巴」被静默接受
	if _, err := dec.Token(); err != io.EOF {
		return errors.New("JSON 之后还有多余内容")
	}
	return nil
}

// ValidUTF8 判断字节串是否为合法 UTF-8。归一化 bytes 列时用。
func ValidUTF8(b []byte) bool { return utf8.Valid(b) }
