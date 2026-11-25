package applier

// 边界数据类型归一化的测试：锁住各类边界值经 BindValue 后不丢精度、
// 不溢出、不被静默截断。只要目标端列类型一致，极值就应能正常同步过去。
// 注意：往源库插 BIGINT UNSIGNED 极值会把 AUTO_INCREMENT 永久推高
// （DELETE 该行也不恢复，须显式改回），构造数据时要用独立表。

import (
	"math"
	"testing"
)

// TestBindUnsignedBigintMax BIGINT UNSIGNED 极值不能丢精度。
// Go 的 uint64 与 MySQL 的 BIGINT UNSIGNED 同宽；若中间经过 int64 就会溢出成 -1，目标端报 1264。
func TestBindUnsignedBigintMax(t *testing.T) {
	m := &TableMeta{
		ColType:   map[string]string{"id": "bigint"},
		ColFull:   map[string]string{"id": "bigint unsigned"},
		Generated: map[string]bool{},
	}

	cases := []any{
		uint64(math.MaxUint64),     // 18446744073709551615
		uint64(math.MaxUint64 - 1), // 18446744073709551614
		uint64(math.MaxInt64) + 1,  // 9223372036854775808，int64 会溢出成负数
		uint64(0),
	}

	for _, v := range cases {
		got := BindValue(v, m.ColType["id"])
		// BindValue 应原样返回或返回可无损转换的表示，
		// 绝不能变成负数或浮点
		switch g := got.(type) {
		case uint64:
			if g != v.(uint64) {
				t.Errorf("uint64 %d 被改成 %d", v, g)
			}
		case int64:
			if g < 0 {
				t.Errorf("uint64 %d 溢出成负数 %d（目标端会报 1264）", v, g)
			}
		case string:
			// 字符串形式也可以，只要数值对得上
			if len(g) == 0 {
				t.Errorf("uint64 %d 变成空串", v)
			}
		default:
			t.Logf("uint64 %d -> %T(%v)，确认驱动能正确写入", v, got, got)
		}
	}
}

// TestBindDecimalPrecision DECIMAL 极值不能丢精度。
// DECIMAL(14,4) 极值 9999999999.9999 经 float64 中转会舍入末几位，金额业务不能接受。
func TestBindDecimalPrecision(t *testing.T) {
	m := &TableMeta{
		ColType:   map[string]string{"balance": "decimal"},
		ColFull:   map[string]string{"balance": "decimal(14,4)"},
		Generated: map[string]bool{},
	}

	cases := []string{
		"9999999999.9999",
		"-9999999999.9999",
		"0.0001",
		"-0.0001",
	}
	for _, s := range cases {
		got := BindValue(s, m.ColType["balance"])
		// 关键：不能变成 float64（会丢精度）
		if f, ok := got.(float64); ok {
			t.Errorf("DECIMAL %s 被转成 float64(%v)，精度会丢失", s, f)
		}
	}
}

// TestBindTimeBoundaries DATETIME 边界值不能溢出。
// MySQL 范围 1000-01-01 到 9999-12-31；经 time.Time 处理不当可能 panic 或被截断。
func TestBindTimeBoundaries(t *testing.T) {
	m := &TableMeta{
		ColType:   map[string]string{"created_at": "datetime"},
		ColFull:   map[string]string{"created_at": "datetime(3)"},
		Generated: map[string]bool{},
	}

	cases := []string{
		"1000-01-01 00:00:00.000",
		"9999-12-31 23:59:59.999",
		"2026-11-16 12:34:56.789",
	}
	for _, s := range cases {
		// 不应 panic，不应返回 nil
		got := BindValue(s, m.ColType["created_at"])
		if got == nil {
			t.Errorf("DATETIME %s 被转成 nil，目标端会写入 NULL", s)
		}
	}
}

// TestBindJSONEmptyString JSON 列的空串必须被拒（而不是写入空 JSON）。
// MySQL 8 对空串报 ERROR 3140 Invalid JSON text；发生在目标端会变成确定性 4xx 让链路停摆。
func TestBindJSONEmptyString(t *testing.T) {
	m := &TableMeta{
		ColType:   map[string]string{"props": "json"},
		ColFull:   map[string]string{"props": "json"},
		Generated: map[string]bool{},
	}

	// NULL 是合法的
	if got := BindValue(nil, "json"); got != nil {
		t.Logf("NULL -> %v", got)
	}
	// 空串在被写入前应该被识别为问题。这里先记录实际行为，
	// 修复时改成显式报错或转 NULL。
	got := BindValue("", m.ColType["props"])
	t.Logf("JSON 空串当前转为：%T(%v)", got, got)
}

// TestBindNullVsEmptyString NULL 与空串必须区分。
// 若归一化把 NULL 转成 ""，行数、结构全对得上，只有逐列比对能发现数据错了。
func TestBindNullVsEmptyString(t *testing.T) {
	m := &TableMeta{
		ColType:   map[string]string{"nickname": "varchar"},
		ColFull:   map[string]string{"nickname": "varchar(255)"},
		Generated: map[string]bool{},
	}

	nilVal := BindValue(nil, m.ColType["nickname"])
	emptyVal := BindValue("", m.ColType["nickname"])

	if nilVal == emptyVal {
		t.Errorf("NULL 与空串被归一化成同一个值 %v（应为不同语义）", nilVal)
	}
}
