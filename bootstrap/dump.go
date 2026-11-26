package bootstrap

// 表发现与列清单：只导出订阅范围内的基表；无主键表无法被 CDC 落库，跳过并告警。

import (
	"context"
	"database/sql"
	"fmt"
	"strings"

	"github.com/alexwalt/gocdc-mysql-sync/source"

	core "github.com/alexwalt/gocdc-mysql-sync/common"
)

// table 一张要导出的表。
type table struct {
	DB         string
	Name       string
	Columns    []string // 不含生成列
	PK         []string
	CreateSQL  string
	SourceRows int64
}

func (t *table) qualified() string {
	return core.QuoteIdent(t.DB) + "." + core.QuoteIdent(t.Name)
}

// discoverTables 枚举订阅范围内的基表并读取结构。
func discoverTables(ctx context.Context, conn *sql.Conn, schemas, include []string,
	metaDB string) ([]*table, error) {

	var out []*table
	for _, db := range schemas {
		if db == metaDB {
			source.LogWarn("跳过元数据库 %s（不属于业务订阅范围）", db)
			continue
		}
		var exists int
		if err := conn.QueryRowContext(ctx,
			"SELECT COUNT(*) FROM information_schema.SCHEMATA WHERE SCHEMA_NAME = ?",
			db).Scan(&exists); err != nil {
			return nil, fmt.Errorf("查询库 %s 是否存在失败：%w", db, err)
		}
		if exists == 0 {
			return nil, fmt.Errorf("源库不存在库 %s（CDC_SCHEMAS 配置错误？）", db)
		}

		rows, err := conn.QueryContext(ctx,
			"SELECT TABLE_NAME FROM information_schema.TABLES "+
				"WHERE TABLE_SCHEMA = ? AND TABLE_TYPE = 'BASE TABLE' ORDER BY TABLE_NAME", db)
		if err != nil {
			return nil, fmt.Errorf("枚举库 %s 的表失败：%w", db, err)
		}
		var names []string
		for rows.Next() {
			var name string
			if err := rows.Scan(&name); err != nil {
				rows.Close()
				return nil, err
			}
			names = append(names, name)
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return nil, err
		}

		for _, name := range names {
			if len(include) > 0 && !contains(include, name) {
				continue
			}
			cols, pk, err := tableColumns(ctx, conn, db, name)
			if err != nil {
				return nil, err
			}
			if len(cols) == 0 {
				source.LogWarn("跳过 %s.%s：没有可写列", db, name)
				continue
			}
			if len(pk) == 0 {
				source.LogWarn("跳过 %s.%s：无主键表无法被 CDC 落库，初始化也不导入", db, name)
				continue
			}
			create, err := showCreateTable(ctx, conn, db, name)
			if err != nil {
				return nil, err
			}
			out = append(out, &table{DB: db, Name: name, Columns: cols, PK: pk, CreateSQL: create})
		}
	}
	return out, nil
}

// tableColumns 返回可写列（排除 VIRTUAL/STORED 生成列）与主键列。
func tableColumns(ctx context.Context, conn *sql.Conn, db, tbl string) ([]string, []string, error) {
	rows, err := conn.QueryContext(ctx,
		"SELECT COLUMN_NAME, EXTRA FROM information_schema.COLUMNS "+
			"WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? ORDER BY ORDINAL_POSITION", db, tbl)
	if err != nil {
		return nil, nil, fmt.Errorf("读取 %s.%s 列失败：%w", db, tbl, err)
	}
	var cols []string
	for rows.Next() {
		var name, extra string
		if err := rows.Scan(&name, &extra); err != nil {
			rows.Close()
			return nil, nil, err
		}
		if isGeneratedExtra(extra) {
			continue
		}
		cols = append(cols, name)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, nil, err
	}

	rows, err = conn.QueryContext(ctx,
		"SELECT COLUMN_NAME FROM information_schema.STATISTICS "+
			"WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? AND INDEX_NAME = 'PRIMARY' "+
			"ORDER BY SEQ_IN_INDEX", db, tbl)
	if err != nil {
		return nil, nil, fmt.Errorf("读取 %s.%s 主键失败：%w", db, tbl, err)
	}
	var pk []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			rows.Close()
			return nil, nil, err
		}
		pk = append(pk, name)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, nil, err
	}
	return cols, pk, nil
}

// isGeneratedExtra 只认 VIRTUAL/STORED 生成列；DEFAULT_GENERATED 是普通列，可写。
func isGeneratedExtra(extra string) bool {
	for _, w := range strings.Fields(strings.ToUpper(extra)) {
		if w == "VIRTUAL" || w == "STORED" {
			return true
		}
	}
	return false
}

func showCreateTable(ctx context.Context, conn *sql.Conn, db, tbl string) (string, error) {
	q := "SHOW CREATE TABLE " + core.QuoteIdent(db) + "." + core.QuoteIdent(tbl)
	var name, ddl string
	if err := conn.QueryRowContext(ctx, q).Scan(&name, &ddl); err != nil {
		return "", fmt.Errorf("读取 %s.%s 建表语句失败：%w", db, tbl, err)
	}
	return ddl, nil
}

func contains(list []string, s string) bool {
	for _, v := range list {
		if v == s {
			return true
		}
	}
	return false
}
