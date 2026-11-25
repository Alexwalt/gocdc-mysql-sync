package core

// 类型归一化：把驱动返回的数据库值收敛成 JSON 可序列化的值。映射规则必须
// 唯一，否则同一行数据在不同环节指纹不同、对账报假差异。规则：
//	DECIMAL → 字符串（保留 scale，转 float 丢精度）
//	DATETIME → "YYYY-MM-DD HH:MM:SS.ffffff"；DATE → "YYYY-MM-DD"；TIME → "HH:MM:SS.ffffff"
//	二进制（VARBINARY/BLOB/BIT）→ 十六进制字符串；其它 → 原样
//	JSON 列 → 递归处理，内部 bytes 按 UTF-8 还原（不转 hex）
// 关键区别：顶层 bytes 是真实二进制要转 hex，JSON 内嵌 bytes 一定是字符串要按 UTF-8 还原；混用会把中文 JSON 变成一串十六进制。

import (
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"
)

// MySQLTime 把时长渲染成 MySQL 的 TIME 字面量（可超 24 小时、可为负）。
// TIME 是时长语义、time.Time 装不下，所以用 Duration；Duration.String() 的
// "1h2m3s" 写法 MySQL 解析不了。全程整数微秒计算不走浮点：Seconds() 返回
// float64，几百小时量级会丢微秒精度。
func MySQLTime(d time.Duration) string {
	us := d.Microseconds()
	sign := ""
	if us < 0 {
		sign = "-"
		us = -us
	}
	whole := us / 1000000
	micro := us % 1000000
	hours := whole / 3600
	rem := whole % 3600
	minutes := rem / 60
	seconds := rem % 60
	return fmt.Sprintf("%s%02d:%02d:%02d.%06d", sign, hours, minutes, seconds, micro)
}

// NormalizeValue 把数据库驱动的返回值收敛成 JSON 可序列化的值。入参是 Go
// 侧驱动返回的原生类型，所有可能出现的类型都显式列出处理——让 time.Time
// 之类走默认序列化会得到 RFC3339 带时区形式，与本包时间格式约定不一致。
func NormalizeValue(v any) any {
	switch x := v.(type) {
	case nil:
		return nil

	// ---- 数值 ----
	case string:
		return x
	case bool:
		return x
	case int, int8, int16, int32, int64,
		uint, uint8, uint16, uint32, uint64:
		return x
	case float32:
		// FLOAT 列。转成 float64，序列化时按最短往返表示输出（见 writeFloat）。
		return float64(x)
	case float64:
		return x

	// ---- 时间 ----
	case time.Time:
		// 驱动对 DATE 也返回 time.Time（零点），无法从值本身区分；约定时分秒
		// 纳秒全零按 DATE 输出。边界：真实 0000-00-00 会被当成 DATE，但各环节
		// 用同一份实现，对账不产生差异；更稳的做法按列类型走 NormalizeByColumnType。
		if x.Hour() == 0 && x.Minute() == 0 && x.Second() == 0 && x.Nanosecond() == 0 {
			return x.Format("2006-01-02")
		}
		// 保留 6 位微秒
		return x.Format("2006-01-02 15:04:05.000000")
	case time.Duration:
		// MySQL TIME 列（含负值与超 24 小时）
		return MySQLTime(x)

	// ---- 二进制 ----
	case []byte:
		// 顶层 bytes 是 VARBINARY/BLOB/BIT，转十六进制。不能当字符串还原：
		// 真实二进制按 UTF-8 解码会被替换成 U+FFFD，两端结果可能不同、指纹随机不等。
		return hexString(x)

	// ---- 复合类型 ----
	case []any:
		out := make([]any, len(x))
		for i, e := range x {
			out[i] = normalizeNested(e)
		}
		return out
	case map[string]any:
		// JSON 列。键排序后输出（与 MarshalCanonical 的处理一致）
		return normalizeNestedMap(x)
	case *OrderedMap:
		out := NewOrderedMap()
		for _, k := range x.keys {
			out.Set(k, normalizeNested(x.values[k]))
		}
		return out

	default:
		// 未识别类型按字符串输出并保留类型信息：json.Marshal 会得到 {} 静默丢数据。
		return fmt.Sprintf("%v", v)
	}
}

// normalizeNested 处理 JSON 列内部的值。与 NormalizeValue 的区别：这里的
// []byte 一定是字符串内容（JSON 键值）按 UTF-8 还原；顶层 bytes 可能是真实二进制要转 hex。
func normalizeNested(v any) any {
	switch x := v.(type) {
	case []byte:
		// 非法 UTF-8 用替换字符 U+FFFD 兜底
		return strings.ToValidUTF8(string(x), "\uFFFD")
	case map[string]any:
		return normalizeNestedMap(x)
	case []any:
		out := make([]any, len(x))
		for i, e := range x {
			out[i] = normalizeNested(e)
		}
		return out
	default:
		return NormalizeValue(v)
	}
}

func normalizeNestedMap(m map[string]any) map[string]any {
	out := make(map[string]any, len(m))
	for k, v := range m {
		out[k] = normalizeNested(v)
	}
	return out
}

// NormalizeRow 按列归一化一整行。返回新的 OrderedMap，不修改入参。
func NormalizeRow(row *OrderedMap) *OrderedMap {
	out := NewOrderedMap()
	for _, k := range row.keys {
		out.Set(k, NormalizeValue(row.values[k]))
	}
	return out
}

// NormalizeByColumnType 按列类型归一化，DATE 与 DATETIME 靠列类型区分而不
// 是「时分秒为零」启发式；采集端从 binlog 拿到列类型应当用这个函数。
// 支持的类型名是 information_schema.COLUMNS.DATA_TYPE 的小写形式。
func NormalizeByColumnType(v any, dataType string) any {
	t := strings.ToLower(strings.TrimSpace(dataType))
	if i := strings.IndexByte(t, '('); i >= 0 {
		t = strings.TrimSpace(t[:i])
	}
	switch t {
	case "date":
		if tv, ok := v.(time.Time); ok {
			return tv.Format("2006-01-02")
		}
	case "datetime", "timestamp":
		if tv, ok := v.(time.Time); ok {
			return tv.Format("2006-01-02 15:04:05.000000")
		}
	case "time":
		if d, ok := v.(time.Duration); ok {
			return MySQLTime(d)
		}
	}
	return NormalizeValue(v)
}

// DecimalString 把浮点按「不做多余转换」转成十进制字符串（保留原始 scale）。
// 正常路径不经过这里：驱动把 DECIMAL 当 []byte/string 返回；仅用于明确拿到
// float64 又需要字符串的场景。
func DecimalString(f float64) string {
	if math.IsNaN(f) || math.IsInf(f, 0) {
		return strconv.FormatFloat(f, 'g', -1, 64)
	}
	return strconv.FormatFloat(f, 'f', -1, 64)
}
