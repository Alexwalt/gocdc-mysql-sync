package main

import (
	"fmt"
	"slices"
	"strings"
)

type comparisonIssue struct {
	Table  string `json:"table"`
	Reason string `json:"reason"`
	Error  bool   `json:"error,omitempty"`
}

type comparisonSummary struct {
	Equal     int               `json:"equal"`
	Different int               `json:"different"`
	Errors    int               `json:"errors"`
	Preview   []comparisonIssue `json:"preview"`
}

func summarizeComparison(kind string, rows []comparisonRow) *comparisonSummary {
	s := &comparisonSummary{Preview: []comparisonIssue{}}
	for _, row := range rows {
		if row.Equal {
			s.Equal++
			continue
		}
		errorFound := !row.TargetMissing && (row.Error || row.Source == "" || row.Target == "")
		issue := comparisonIssue{Table: row.Table, Error: errorFound}
		if errorFound {
			s.Errors++
			issue.Reason = "源端或目标端核对失败"
			if kind == "schema" && row.Source != "" && row.Target == "" {
				issue.Reason = "目标表缺失或无法读取定义"
			}
		} else {
			s.Different++
			issue.Reason = strings.Join(comparisonReasons(kind, row, 2), "；")
		}
		if len(s.Preview) < 5 {
			s.Preview = append(s.Preview, issue)
		}
	}
	return s
}

func comparisonReasons(kind string, row comparisonRow, limit int) []string {
	if kind == "schema" {
		if row.TargetMissing {
			return []string{"目标端缺表"}
		}
		var reasons []string
		left, labels, leftOrder := schemaObjects(row.Source)
		right, targetLabels, rightOrder := schemaObjects(row.Target)
		keys := make([]string, 0, len(left)+len(right))
		for k := range left {
			keys = append(keys, k)
		}
		for k, v := range targetLabels {
			if _, ok := left[k]; !ok {
				keys = append(keys, k)
				labels[k] = v
			}
		}
		slices.Sort(keys)
		for _, k := range keys {
			x, a := left[k]
			y, b := right[k]
			switch {
			case !a:
				reasons = append(reasons, "仅目标端有"+labels[k])
			case !b:
				reasons = append(reasons, "仅源端有"+labels[k])
			case x != y:
				reasons = append(reasons, labels[k]+"的定义不同")
			}
		}
		commonOrder := func(order []string, other map[string]string) []string {
			return slices.DeleteFunc(slices.Clone(order), func(key string) bool { _, ok := other[key]; return !ok })
		}
		if !slices.Equal(commonOrder(leftOrder, right), commonOrder(rightOrder, left)) {
			reasons = append(reasons, "共同列的排列顺序不同")
		}
		if len(reasons) == 0 {
			return []string{"建表定义不同"}
		}
		if len(reasons) > limit {
			return append(reasons[:limit], fmt.Sprintf("另有 %d 项", len(reasons)-limit))
		}
		return reasons
	}
	var differences []string
	left, _, _ := strings.Cut(row.Source, " 行")
	right, _, _ := strings.Cut(row.Target, " 行")
	if left != right {
		differences = append(differences, "行数不同（源 "+left+" / 目标 "+right+"）")
	}
	var sourceOnly, targetOnly, changed int
	for _, d := range row.RowDiffs {
		if d.Counts != nil {
			sourceOnly += d.Counts.OnlySrc
			targetOnly += d.Counts.OnlyDst
			changed += d.Counts.Changed
		}
	}
	var observed []string
	if sourceOnly > 0 {
		observed = append(observed, fmt.Sprintf("仅源端 %d 行", sourceOnly))
	}
	if targetOnly > 0 {
		observed = append(observed, fmt.Sprintf("仅目标端 %d 行", targetOnly))
	}
	if changed > 0 {
		observed = append(observed, fmt.Sprintf("值不同 %d 行", changed))
	}
	if len(observed) > 0 {
		differences = append(differences, "已定位 "+strings.Join(observed, "、"))
	}
	if len(differences) == 0 {
		differences = append(differences, "内容校验值不同")
	}
	return differences
}

func schemaObjects(ddl string) (map[string]string, map[string]string, []string) {
	objects, labels := map[string]string{}, map[string]string{}
	var order []string
	for _, raw := range strings.Split(schemaComparisonDDL(ddl), "\n") {
		line := strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(raw), ","))
		if strings.HasPrefix(line, "CREATE TABLE") || line == "" {
			continue
		}
		if strings.HasPrefix(line, ")") {
			objects["~options"], labels["~options"] = line, "表选项"
			continue
		}
		quotedName := func(line string) string {
			_, after, ok := strings.Cut(line, "`")
			if !ok {
				return ""
			}
			name, _, ok := strings.Cut(after, "`")
			if !ok {
				return ""
			}
			return name
		}
		key, label := "", ""
		switch {
		case strings.HasPrefix(line, "`"):
			name := quotedName(line)
			key = "column:" + name
			label = "列 " + name
			order = append(order, key)
		case strings.HasPrefix(line, "PRIMARY KEY"):
			key, label = "primary", "主键"
		case strings.HasPrefix(line, "CONSTRAINT"):
			name := quotedName(line)
			key = "constraint:" + name
			label = "约束 " + name + " 的"
		case strings.Contains(line, "KEY "):
			name := quotedName(line)
			key = "index:" + name
			label = "索引 " + name + " 的"
		default:
			key = "other:" + line
			label = "结构定义"
		}
		objects[key], labels[key] = line, label
	}
	return objects, labels, order
}
