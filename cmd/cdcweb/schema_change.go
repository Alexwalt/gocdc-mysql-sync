package main

import (
	"regexp"
	"slices"
	"strings"
)

type schemaChangeProposal struct {
	SQL   []string `json:"sql,omitempty"`
	Notes []string `json:"notes,omitempty"`
}

type schemaDefinition struct {
	key        string
	kind       string
	identifier string
	text       string
}

// Keep definitions from SHOW CREATE TABLE verbatim. In particular, splitting on
// commas would break expressions, default values and composite keys.
var schemaDefinitionStart = regexp.MustCompile("^(?:((?:(?:UNIQUE|FULLTEXT|SPATIAL) )?KEY|CONSTRAINT) )?(`(?:[^`]+|``)+`) ")

func schemaDefinitions(ddl, header string) ([]schemaDefinition, string, bool) {
	first, rest, ok := strings.Cut(ddl, "\n")
	end := strings.LastIndex(rest, "\n)")
	if !ok || first != header || end < 0 {
		return nil, "", false
	}
	var defs []schemaDefinition
	seen := map[string]bool{}
	for _, raw := range strings.Split(rest[:end], "\n") {
		if !strings.HasPrefix(raw, "  ") || hasOpenSchemaQuote(raw) {
			return nil, "", false
		}
		def := schemaDefinition{text: strings.TrimSuffix(strings.TrimSpace(raw), ",")}
		switch {
		case strings.HasPrefix(def.text, "PRIMARY KEY "):
			def.kind = "PRIMARY KEY"
			def.key = def.kind
		default:
			match := schemaDefinitionStart.FindStringSubmatch(def.text)
			if match == nil {
				return nil, "", false
			}
			def.identifier = match[2]
			switch {
			case match[1] == "CONSTRAINT":
				def.kind = "约束"
			case strings.HasSuffix(match[1], "KEY"):
				def.kind = "索引"
			default:
				def.kind = "列"
			}
			def.key = def.kind + " " + def.identifier
		}
		if seen[def.key] {
			return nil, "", false
		}
		seen[def.key] = true
		defs = append(defs, def)
	}
	return defs, autoIncrementOption.ReplaceAllString(rest[end+1:], "$1"), true
}

func suggestSchemaChange(schema string, row comparisonRow) *schemaChangeProposal {
	result := &schemaChangeProposal{}
	if (row.Error && !row.TargetMissing) || row.Source == "" ||
		!sqlIdentifier.MatchString(schema) || !sqlIdentifier.MatchString(row.Table) {
		result.Notes = append(result.Notes, "请先确认两端表定义可读，再重新对比。")
		return result
	}
	table := quoted(schema) + "." + quoted(row.Table)
	header := "CREATE TABLE " + quoted(row.Table) + " ("
	if row.TargetMissing {
		if body, ok := strings.CutPrefix(row.Source, header+"\n"); ok {
			result.SQL = []string{"CREATE TABLE " + table + " (\n" + strings.TrimSuffix(body, ";") + ";"}
			result.Notes = append(result.Notes, "在目标库建空表。若有外键，请先确认引用表已存在。")
		} else {
			result.Notes = append(result.Notes, "无法识别源端建表定义，请使用源端 SHOW CREATE TABLE 核对。")
		}
		return result
	}
	source, sourceOptions, sourceOK := schemaDefinitions(row.Source, header)
	target, targetOptions, targetOK := schemaDefinitions(row.Target, header)
	if !sourceOK || !targetOK {
		result.Notes = append(result.Notes, "当前表定义需要人工处理，请核对两端建表语句。")
		return result
	}
	srcByKey, dstByKey := map[string]string{}, map[string]string{}
	var srcColumns, dstColumns []string
	for _, def := range source {
		srcByKey[def.key] = def.text
	}
	for _, def := range target {
		dstByKey[def.key] = def.text
		if _, exists := srcByKey[def.key]; !exists {
			result.Notes = append(result.Notes, "仅目标端存在 "+def.key+"，请确认保留或单独处理。")
		} else if def.kind == "列" {
			dstColumns = append(dstColumns, def.key)
		}
	}
	previousColumn := ""
	var columns, indexes, constraints []string
	for _, def := range source {
		old, exists := dstByKey[def.key]
		switch def.kind {
		case "列":
			if exists {
				srcColumns = append(srcColumns, def.key)
				if comparableColumnDefinition(old) != comparableColumnDefinition(def.text) {
					columns = append(columns, "MODIFY COLUMN "+def.text)
				}
			} else {
				position := " FIRST"
				if previousColumn != "" {
					position = " AFTER " + previousColumn
				}
				columns = append(columns, "ADD COLUMN "+def.text+position)
			}
			previousColumn = def.identifier
		case "索引":
			if !exists {
				indexes = append(indexes, "ADD "+def.text)
			} else if old != def.text {
				indexes = append(indexes, "DROP INDEX "+def.identifier+", ADD "+def.text)
			}
		case "约束":
			if !exists {
				constraints = append(constraints, "ADD "+def.text)
			} else if old != def.text {
				result.Notes = append(result.Notes, def.key+"定义不同，请核对引用关系后单独修改。")
			}
		case "PRIMARY KEY":
			if old != def.text {
				result.Notes = append(result.Notes, "主键定义不同，请核对数据和引用关系后单独处理。")
			}
		}
	}
	for _, clauses := range [][]string{columns, indexes, constraints} {
		for _, clause := range clauses {
			result.SQL = append(result.SQL, "ALTER TABLE "+table+" "+clause+";")
		}
	}
	if !slices.Equal(srcColumns, dstColumns) {
		result.Notes = append(result.Notes, "两端已有列的顺序不同，请单独核对列顺序。")
	}
	if sourceOptions != targetOptions {
		result.Notes = append(result.Notes, "表选项不同，请核对引擎、字符集、分区等设置。")
	}
	if len(result.SQL) == 0 && len(result.Notes) == 0 {
		result.Notes = append(result.Notes, "请核对两端建表语句。")
	}
	return result
}
