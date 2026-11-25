package applier

// 报文 → 绑定参数 的端到端链路测试。
//
// # 为什么单独写（2026-11-16 教训）
//
// bit 列的 1406 问题单测全绿却没修好，原因是测试里手工构造 int64(1)，
// 而真实报文经 UseNumber 解码后所有数字都是 json.Number。
// 类型 switch 匹配不到，落到 return value 原样返回。
//
// 这一组从**报文原文**出发（模拟真实 HTTP 请求体），走完整链路：
//   报文 JSON → UseNumber 解码 → PickColumns → bindAll → 可绑定的参数
// 断言最终参数的类型符合目标列要求。

import (
	"bytes"
	"encoding/json"
	"testing"

	core "github.com/alexwalt/gocdc-mysql-sync/common"
)

// TestWireToBindFullChain 报文经完整链路后，各列类型的绑定值正确。
//
// 关键：输入是 JSON 文本（不是 Go 值），走 UseNumber 解码，
// 与真实 sink 处理 /v1/batch 的行为一致。
func TestWireToBindFullChain(t *testing.T) {
	cases := []struct {
		name     string
		colType  string // 目标库 DATA_TYPE
		wireJSON string // 报文里的 JSON 原文
		pickCol  string // 断言哪一列；空表示取第一个非 id 列
		check    func(t *testing.T, got any)
	}{
		{
			name:     "bit 列报文里是数字 1",
			colType:  "bit",
			wireJSON: `{"id":6,"use_status":1}`,
			check: func(t *testing.T, got any) {
				b, ok := got.([]byte)
				if !ok {
					t.Fatalf("bit 列应绑定 []byte，实际 %T(%v)——"+
						"绑 int64 会让 MySQL 报 1406", got, got)
				}
				if len(b) == 0 || b[len(b)-1] != 1 {
					t.Errorf("最低字节应为 1，实际 %x", b)
				}
			},
		},
		{
			name:     "bit 列报文里是 0",
			colType:  "bit",
			wireJSON: `{"id":7,"use_status":0}`,
			check: func(t *testing.T, got any) {
				b, ok := got.([]byte)
				if !ok {
					t.Fatalf("应绑定 []byte，实际 %T", got)
				}
				if b[len(b)-1] != 0 {
					t.Errorf("最低字节应为 0，实际 %x", b)
				}
			},
		},
		{
			name:     "bit 列报文里是十六进制字符串",
			colType:  "bit",
			wireJSON: `{"id":8,"use_status":"01"}`,
			check: func(t *testing.T, got any) {
				b, ok := got.([]byte)
				if !ok {
					t.Fatalf("应绑定 []byte，实际 %T", got)
				}
				if len(b) != 1 || b[0] != 1 {
					t.Errorf("应为 [01]，实际 %x", b)
				}
			},
		},
		{
			name:     "varchar 中文保持字符串",
			colType:  "varchar",
			wireJSON: `{"id":1,"name":"测试门票"}`,
			check: func(t *testing.T, got any) {
				if s, ok := got.(string); !ok || s != "测试门票" {
					t.Errorf("应保持字符串「测试门票」，实际 %T(%v)", got, got)
				}
			},
		},
		{
			name:     "text 含 emoji",
			colType:  "text",
			wireJSON: `{"id":2,"name":"测试😀"}`,
			check: func(t *testing.T, got any) {
				if s, ok := got.(string); !ok || s != "测试😀" {
					t.Errorf("应保持字符串，实际 %T(%v)", got, got)
				}
			},
		},
		{
			name:     "bigint 保持整数",
			colType:  "bigint",
			wireJSON: `{"id":9007199254740993,"n":1}`,
			check: func(t *testing.T, got any) {
				// json.Number 原样绑定即可，驱动会转成整数
				switch v := got.(type) {
				case json.Number:
					if n, err := v.Int64(); err != nil || n != 9007199254740993 {
						t.Errorf("大整数丢了精度：%v", v)
					}
				case int64:
					if v != 9007199254740993 {
						t.Errorf("大整数丢了精度：%v", v)
					}
				default:
					t.Errorf("应为 json.Number 或 int64，实际 %T(%v)", got, got)
				}
			},
			// 这一列要断言的是主键 id 本身，取 id 的绑定值
			pickCol: "id",
		},
		{
			name:     "varbinary 十六进制还原成字节",
			colType:  "varbinary",
			wireJSON: `{"id":3,"cipher":"deadbeef"}`,
			check: func(t *testing.T, got any) {
				b, ok := got.([]byte)
				if !ok {
					t.Fatalf("应绑定 []byte，实际 %T", got)
				}
				want := []byte{0xde, 0xad, 0xbe, 0xef}
				if len(b) != len(want) {
					t.Fatalf("长度 %d，期望 %d", len(b), len(want))
				}
				for i := range b {
					if b[i] != want[i] {
						t.Errorf("第 %d 字节 %#x，期望 %#x", i, b[i], want[i])
					}
				}
			},
		},
		{
			name:     "json 列保持字符串",
			colType:  "json",
			wireJSON: `{"id":4,"j":"{\"a\":10.0}"}`,
			check: func(t *testing.T, got any) {
				if s, ok := got.(string); !ok || s != `{"a":10.0}` {
					t.Errorf("应保持 JSON 字符串，实际 %T(%v)", got, got)
				}
			},
		},
		{
			name:     "NULL 值保持 nil",
			colType:  "varchar",
			wireJSON: `{"id":5,"name":null}`,
			check: func(t *testing.T, got any) {
				if got != nil {
					t.Errorf("NULL 应保持 nil，实际 %T(%v)", got, got)
				}
			},
		},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			// 1) 按真实方式解码报文
			var row *core.OrderedMap
			dec := json.NewDecoder(bytes.NewReader([]byte(c.wireJSON)))
			dec.UseNumber()
			var raw map[string]json.RawMessage
			if err := dec.Decode(&raw); err != nil {
				t.Fatalf("解码报文失败：%v", err)
			}
			row = decodeOrdered(raw)

			// 2) 构造目标表元信息（只有这一列 + 主键）
			cols := row.Keys()
			meta := &TableMeta{
				ColType: map[string]string{},
				ColFull: map[string]string{},
				PK:      []string{"id"},
			}
			for _, k := range cols {
				meta.Columns = append(meta.Columns, ColumnMeta{Name: k, DataType: "x"})
				if k == "id" {
					meta.ColType[k] = "bigint"
					meta.Writable = append(meta.Writable, k)
				} else {
					meta.ColType[k] = c.colType
					meta.Writable = append(meta.Writable, k)
				}
				meta.ColFull[k] = c.colType
			}

			// 3) 走 PickColumns + bindAll（与真实落库路径一致）
			got, err := pickAndBind(meta, row, c.pickCol)
			if err != nil {
				t.Fatalf("绑定失败：%v", err)
			}
			c.check(t, got)
		})
	}
}

// decodeOrdered 把解码后的 map 转成 OrderedMap（按 key 排序保证确定性）。
func decodeOrdered(raw map[string]json.RawMessage) *core.OrderedMap {
	out := core.NewOrderedMap()
	keys := make([]string, 0, len(raw))
	for k := range raw {
		keys = append(keys, k)
	}
	// 主键 id 排在最前，便于断言
	for i := 0; i < len(keys); i++ {
		for j := i + 1; j < len(keys); j++ {
			if keys[j] < keys[i] {
				keys[i], keys[j] = keys[j], keys[i]
			}
		}
	}
	for _, k := range keys {
		var v any
		d := json.NewDecoder(bytes.NewReader(raw[k]))
		d.UseNumber()
		d.Decode(&v)
		out.Set(k, v)
	}
	return out
}

// pickAndBind 走 PickColumns + bindAll，返回指定列的绑定值。
//
// pickCol 为空时返回第一个非 id 列（用于测普通业务列）。
func pickAndBind(m *TableMeta, row *core.OrderedMap, pickCol string) (any, error) {
	cols, vals, err := (&Applier{}).PickColumns(m, row.ToMap(), "db", "tbl", row.Keys())
	if err != nil {
		return nil, err
	}
	bound := bindAll(m, cols, vals)

	if pickCol != "" {
		for i, c := range cols {
			if c == pickCol {
				return bound[i], nil
			}
		}
		return nil, nil
	}
	for i, c := range cols {
		if c != "id" {
			return bound[i], nil
		}
	}
	return nil, nil
}
