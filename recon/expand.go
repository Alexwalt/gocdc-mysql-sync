package recon

// 表名通配符展开。支持 库.表（精确）、库.*（全库）、库.前缀*（前缀）三种写法。
//
// 「库里哪些表能对账」由目标端 ListTables 回答（以目标端实际存在的表为准）。
// 只展开单列整数主键的表、主键列名一并带回——无主键/复合主键/字符串主键的表
// 每张都会报错，真正的差异会被淹没在几十条错误里。

import (
	"fmt"
	"sort"
	"strings"
)

// TableSpec 一个待对账的表（展开后）。
type TableSpec struct {
	DB    string
	Table string
	// PK 主键列名。展开时会带上实际主键名，精确匹配时用命令行给的 --pk。
	PK string
	// Expanded 是否由通配符展开而来（用于日志区分）
	Expanded bool
}

// HasWildcard 判断一个表规格是否含通配符。
func HasWildcard(spec string) bool {
	return strings.Contains(spec, "*")
}

// ExpandTableSpec 把命令行给的表规格展开成具体的表清单。
// 只有含通配符的规格才查库；精确匹配不查库，表不存在时由 ReconTable
// 报错，而不是在展开阶段就失败。
func ExpandTableSpec(specs []string, dst Side) ([]TableSpec, error) {
	var out []TableSpec
	// 缓存：同一个库的 * 查询只做一次
	listed := map[string][]TableInfo{}

	for _, raw := range specs {
		spec := strings.TrimSpace(raw)
		if spec == "" {
			continue
		}

		if !HasWildcard(spec) {
			db, table, ok := splitSpec(spec)
			if !ok {
				return nil, fmt.Errorf("表名格式不对：%q（应为 库.表 或 库.*）", spec)
			}
			out = append(out, TableSpec{DB: db, Table: table})
			continue
		}

		db, pattern, ok := splitSpec(spec)
		if !ok {
			return nil, fmt.Errorf("通配符格式不对：%q（应为 库.* 或 库.前缀*）", spec)
		}

		infos, ok := listed[db]
		if !ok {
			var err error
			infos, err = dst.ListTables(db)
			if err != nil {
				return nil, fmt.Errorf("展开 %q 失败：%w", spec, err)
			}
			listed[db] = infos
		}

		prefix := strings.TrimSuffix(pattern, "*")
		var matched int
		for _, info := range infos {
			if !strings.HasPrefix(info.Table, prefix) {
				continue
			}
			out = append(out, TableSpec{
				DB: db, Table: info.Table, PK: info.PK, Expanded: true,
			})
			matched++
		}
		if matched == 0 {
			// 不静默跳过：通配符没匹配上通常是库名写错或该库无可对账的表，
			// 静默返回空清单会让对账「成功」而实际什么都没查。
			return nil, fmt.Errorf("%q 没有匹配到任何可对账的表"+
				"（该库共 %d 张可对账的表；无主键/复合主键/非整数主键的表不支持对账）",
				spec, len(infos))
		}
	}

	// 去重：`app_db.*` 和 `app_db.t_user` 同时给时不重复对账。
	// 保留第一次出现的（显式写法优先于展开的）。
	seen := map[string]bool{}
	dedup := make([]TableSpec, 0, len(out))
	for _, s := range out {
		key := s.DB + "." + s.Table
		if seen[key] {
			continue
		}
		seen[key] = true
		dedup = append(dedup, s)
	}
	return dedup, nil
}

// splitSpec 解析 "库.表" / "库.*" / "库.前缀*"。用第一个点分割：
// 表名里可能有点，用最后一个点会把 "a.b.c" 这类表名解析错。
func splitSpec(s string) (db, table string, ok bool) {
	i := strings.IndexByte(s, '.')
	if i <= 0 || i == len(s)-1 {
		return "", "", false
	}
	return s[:i], s[i+1:], true
}

// SortedTableNames 返回表清单的展示用字符串（按名字排序）。
func SortedTableNames(specs []TableSpec) []string {
	names := make([]string, len(specs))
	for i, s := range specs {
		names[i] = s.DB + "." + s.Table
	}
	sort.Strings(names)
	return names
}
