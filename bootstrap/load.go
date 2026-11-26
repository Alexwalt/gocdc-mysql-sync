package bootstrap

// 导入：建库建表、分批参数化 INSERT、行数校验。值全部走占位符绑定，不拼 SQL 字面量。

import (
	"context"
	"database/sql"
	"fmt"
	"strings"

	"github.com/alexwalt/gocdc-mysql-sync/source"

	core "github.com/alexwalt/gocdc-mysql-sync/common"
)

// loadTables 在目标库建结构并导入数据。已有表默认拒绝，FORCE 时 DROP 重建。
func loadTables(ctx context.Context, srcConn, dstConn *sql.Conn, tables []*table, cfg *Config) error {
	if err := ensureDatabases(ctx, srcConn, dstConn, tables); err != nil {
		return err
	}
	if err := prepareTargetTables(ctx, dstConn, tables, cfg.Force); err != nil {
		return err
	}
	for _, t := range tables {
		if err := copyTable(ctx, srcConn, dstConn, t, cfg); err != nil {
			return err
		}
		source.Log("导入 %s 完成：%d 行", t.qualified(), t.SourceRows)
	}
	return nil
}

// ensureDatabases 目标库缺库时按源库定义建库。
func ensureDatabases(ctx context.Context, srcConn, dstConn *sql.Conn, tables []*table) error {
	seen := map[string]bool{}
	for _, t := range tables {
		if seen[t.DB] {
			continue
		}
		seen[t.DB] = true
		var exists int
		if err := dstConn.QueryRowContext(ctx,
			"SELECT COUNT(*) FROM information_schema.SCHEMATA WHERE SCHEMA_NAME = ?",
			t.DB).Scan(&exists); err != nil {
			return fmt.Errorf("查询目标库 %s 是否存在失败：%w", t.DB, err)
		}
		if exists > 0 {
			continue
		}
		var name, ddl string
		if err := srcConn.QueryRowContext(ctx,
			"SHOW CREATE DATABASE "+core.QuoteIdent(t.DB)).Scan(&name, &ddl); err != nil {
			return fmt.Errorf("读取源库 %s 建库语句失败：%w", t.DB, err)
		}
		if _, err := dstConn.ExecContext(ctx, ddl); err != nil {
			return fmt.Errorf("在目标库建库 %s 失败：%w", t.DB, err)
		}
		source.Log("已建目标库 %s", t.DB)
	}
	return nil
}

// prepareTargetTables 预检目标表：存在且未 FORCE 时收集后统一报错；FORCE 时先删。
func prepareTargetTables(ctx context.Context, dstConn *sql.Conn, tables []*table, force bool) error {
	var existing []string
	for _, t := range tables {
		var n int
		if err := dstConn.QueryRowContext(ctx,
			"SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?",
			t.DB, t.Name).Scan(&n); err != nil {
			return fmt.Errorf("查询目标表 %s 是否存在失败：%w", t.qualified(), err)
		}
		if n == 0 {
			continue
		}
		existing = append(existing, t.qualified())
		if force {
			if _, err := dstConn.ExecContext(ctx, "DROP TABLE "+t.qualified()); err != nil {
				return fmt.Errorf("删除目标表 %s 失败：%w", t.qualified(), err)
			}
			source.Log("已删除目标表 %s（FORCE）", t.qualified())
		}
	}
	if len(existing) > 0 && !force {
		return fmt.Errorf("目标库已存在 %d 张表：%s。确认要清空重建请设 CDC_BOOTSTRAP_FORCE=1",
			len(existing), strings.Join(existing, ", "))
	}

	current := ""
	for _, t := range tables {
		if current != t.DB {
			if _, err := dstConn.ExecContext(ctx, "USE "+core.QuoteIdent(t.DB)); err != nil {
				return fmt.Errorf("切换目标库 %s 失败：%w", t.DB, err)
			}
			current = t.DB
		}
		if _, err := dstConn.ExecContext(ctx, t.CreateSQL); err != nil {
			return fmt.Errorf("在目标库建表 %s 失败：%w", t.qualified(), err)
		}
	}
	return nil
}

// copyTable 读取快照数据并分批写入目标库。源端计数在同一快照事务内取。
func copyTable(ctx context.Context, srcConn, dstConn *sql.Conn, t *table, cfg *Config) error {
	if err := srcConn.QueryRowContext(ctx,
		"SELECT COUNT(*) FROM "+t.qualified()).Scan(&t.SourceRows); err != nil {
		return fmt.Errorf("统计源表 %s 行数失败：%w", t.qualified(), err)
	}

	cols := quoteList(t.Columns)
	order := ""
	if len(t.PK) > 0 {
		order = " ORDER BY " + quoteList(t.PK)
	}
	rows, err := srcConn.QueryContext(ctx,
		"SELECT "+cols+" FROM "+t.qualified()+order)
	if err != nil {
		return fmt.Errorf("读取源表 %s 失败：%w", t.qualified(), err)
	}
	defer rows.Close()

	prefix := "INSERT INTO " + t.qualified() + " (" + cols + ") VALUES "
	argScratch := make([]any, len(t.Columns))
	ptrs := make([]any, len(t.Columns))
	for i := range argScratch {
		ptrs[i] = &argScratch[i]
	}

	var args []any
	batchRows, batchBytes := 0, 0
	flush := func() error {
		if batchRows == 0 {
			return nil
		}
		sqlText := prefix + placeholders(len(t.Columns), batchRows)
		if _, err := dstConn.ExecContext(ctx, sqlText, args...); err != nil {
			return fmt.Errorf("写入目标表 %s（%d 行/批）失败：%w", t.qualified(), batchRows, err)
		}
		args = args[:0]
		batchRows, batchBytes = 0, 0
		return nil
	}

	for rows.Next() {
		if err := rows.Scan(ptrs...); err != nil {
			return fmt.Errorf("读取源表 %s 行失败：%w", t.qualified(), err)
		}
		for _, v := range argScratch {
			batchBytes += valueSize(v)
			args = append(args, v)
		}
		batchRows++
		if batchRows >= cfg.BatchRows || batchBytes >= cfg.BatchBytes {
			if err := flush(); err != nil {
				return err
			}
		}
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("读取源表 %s 中断：%w", t.qualified(), err)
	}
	return flush()
}

// verifyCounts 逐表比对目标行数与源端快照行数。
func verifyCounts(ctx context.Context, dstConn *sql.Conn, tables []*table) error {
	for _, t := range tables {
		var got int64
		if err := dstConn.QueryRowContext(ctx,
			"SELECT COUNT(*) FROM "+t.qualified()).Scan(&got); err != nil {
			return fmt.Errorf("统计目标表 %s 行数失败：%w", t.qualified(), err)
		}
		if got != t.SourceRows {
			return fmt.Errorf("%s 行数不一致：源端快照 %d，目标端 %d",
				t.qualified(), t.SourceRows, got)
		}
	}
	source.Log("行数校验通过：%d 张表", len(tables))
	return nil
}

func quoteList(cols []string) string {
	q := make([]string, len(cols))
	for i, c := range cols {
		q[i] = core.QuoteIdent(c)
	}
	return strings.Join(q, ",")
}

// placeholders 返回 n 行 × cols 列的占位符串：(?,?,...),(?,?,...)
func placeholders(cols, n int) string {
	one := "(" + strings.TrimSuffix(strings.Repeat("?,", cols), ",") + ")"
	return strings.TrimSuffix(strings.Repeat(one+",", n), ",")
}

// valueSize 估算绑定值占用，用于批次字节上限（不追求精确）。
func valueSize(v any) int {
	switch x := v.(type) {
	case nil:
		return 4
	case []byte:
		return len(x) + 8
	case string:
		return len(x) + 8
	default:
		return 16
	}
}
