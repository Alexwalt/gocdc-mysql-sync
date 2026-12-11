package main

import (
	"regexp"
	"strings"
)

const schemaStringLiteral = `'(?:[^'\\]|\\.|'')*'`

var schemaQuotedTokens = regexp.MustCompile(schemaStringLiteral + `|"(?:[^"\\]|\\.|"")*"|\x60(?:[^\x60]|\x60\x60)*\x60`)

var columnCharsetClause = regexp.MustCompile("^(\x60(?:[^\x60]+|\x60\x60)+\x60 " +
	`(?:(?:var)?char\([0-9]+\)|(?:tiny|medium|long)?text|(?:enum|set)\(` +
	schemaStringLiteral + `(?:,` + schemaStringLiteral + `)*\)))` +
	` CHARACTER SET ([a-z][a-z0-9]*) COLLATE ([a-z][a-z0-9_]*)( |,|$)`)

// MySQL derives a column's character set from its explicit collation. Match
// SHOW CREATE's column type prefix so literals and comments stay untouched.
func comparableColumnDefinition(ddl string) string {
	match := columnCharsetClause.FindStringSubmatch(ddl)
	if match == nil || !strings.HasPrefix(match[3], match[2]+"_") {
		return ddl
	}
	return match[1] + " COLLATE " + match[3] + match[4] + ddl[len(match[0]):]
}

func hasOpenSchemaQuote(line string) bool {
	return strings.ContainsAny(schemaQuotedTokens.ReplaceAllString(line, ""), "'\"`")
}

func schemaComparisonDDL(ddl string) string {
	ddl = compareDDL(ddl)
	if !strings.Contains(ddl, " CHARACTER SET ") {
		return ddl
	}
	lines := strings.Split(ddl, "\n")
	for i, line := range lines {
		if hasOpenSchemaQuote(line) {
			return ddl
		}
		if strings.HasPrefix(line, "  `") {
			lines[i] = "  " + comparableColumnDefinition(line[2:])
		}
	}
	return strings.Join(lines, "\n")
}

func normalizeSchemaComparisons(rows []comparisonRow) {
	for i := range rows {
		row := &rows[i]
		if !row.Equal && !row.Error && !row.TargetMissing && row.Source != "" && row.Target != "" {
			row.Equal = schemaComparisonDDL(row.Source) == schemaComparisonDDL(row.Target)
		}
	}
}
