package main

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/alexwalt/gocdc-mysql-sync/recon"
	"github.com/go-sql-driver/mysql"
)

// replicationConnector owns the engine-specific catalog, validation, synchronization
// and comparison. The scheduler and Web API work with connector-neutral jobs.
type replicationConnector interface {
	tables(context.Context, endpoint, string) ([]catalogTable, error)
	preflight(context.Context, connectionPair, jobSpec, bool) ([]string, error)
	replicate(context.Context, *jobRunner, managedJob, connectionPair) error
	compare(context.Context, connectionPair, jobSpec, string) ([]comparisonRow, error)
}

type mysqlConnector struct{}

var connectors = map[string]replicationConnector{"mysql:mysql": mysqlConnector{}}

func (p connectionPair) driver() replicationConnector {
	key := p.Connector
	if key == "" {
		key = "mysql:mysql"
	}
	return connectors[key]
}

type catalogTable struct {
	Name       string `json:"name"`
	Engine     string `json:"engine"`
	PrimaryKey string `json:"primary_key"`
}

type comparisonRow struct {
	Error         bool                  `json:"error,omitempty"`
	Reasons       []string              `json:"reasons,omitempty"`
	Table         string                `json:"table"`
	Source        string                `json:"source"`
	Target        string                `json:"target"`
	Equal         bool                  `json:"equal"`
	Note          string                `json:"note,omitempty"`
	TargetMissing bool                  `json:"target_missing,omitempty"`
	Change        *schemaChangeProposal `json:"schema_change,omitempty"`
	RowDiffs      []recon.RowDiff       `json:"row_diffs,omitempty"`
}

func randomJobID() (string, error) {
	var b [10]byte
	_, err := rand.Read(b[:])
	return "job-" + hex.EncodeToString(b[:]), err
}

func openDB(e endpoint) (*sql.DB, error) {
	cfg := mysql.NewConfig()
	cfg.User, cfg.Passwd, cfg.Net, cfg.Addr = e.User, e.Password, "tcp", e.address()
	cfg.Timeout, cfg.ReadTimeout, cfg.WriteTimeout = 5*time.Second, 20*time.Second, 20*time.Second
	cfg.AllowNativePasswords = true
	if e.TLS {
		cfg.TLSConfig = "true"
	}
	db, err := sql.Open("mysql", cfg.FormatDSN())
	if err == nil {
		db.SetMaxOpenConns(2)
	}
	return db, err
}

func (mysqlConnector) tables(ctx context.Context, e endpoint, schema string) ([]catalogTable, error) {
	db, err := openDB(e)
	if err != nil {
		return nil, err
	}
	defer db.Close()
	rows, err := db.QueryContext(ctx, `
SELECT t.TABLE_NAME, t.ENGINE,
       COALESCE((SELECT GROUP_CONCAT(k.COLUMN_NAME ORDER BY k.ORDINAL_POSITION)
         FROM information_schema.KEY_COLUMN_USAGE k
         WHERE k.TABLE_SCHEMA=t.TABLE_SCHEMA AND k.TABLE_NAME=t.TABLE_NAME AND k.CONSTRAINT_NAME='PRIMARY'),'')
FROM information_schema.TABLES t WHERE t.TABLE_SCHEMA=? AND t.TABLE_TYPE='BASE TABLE'
ORDER BY t.TABLE_NAME LIMIT 2000`, schema)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []catalogTable{}
	for rows.Next() {
		var t catalogTable
		if err := rows.Scan(&t.Name, &t.Engine, &t.PrimaryKey); err != nil {
			return nil, err
		}
		if sqlIdentifier.MatchString(t.Name) {
			out = append(out, t)
		}
	}
	return out, rows.Err()
}

func (c mysqlConnector) preflight(ctx context.Context, p connectionPair, j jobSpec, initialized bool) ([]string, error) {
	src, err := openDB(p.Source)
	if err != nil {
		return nil, err
	}
	defer src.Close()
	dst, err := openDB(p.Target)
	if err != nil {
		return nil, err
	}
	defer dst.Close()
	var srcID, dstID string
	if err := src.QueryRowContext(ctx, "SELECT @@server_uuid").Scan(&srcID); err != nil {
		return nil, fmt.Errorf("源库连接失败: %w", err)
	}
	if err := dst.QueryRowContext(ctx, "SELECT @@server_uuid").Scan(&dstID); err != nil {
		return nil, fmt.Errorf("目标库连接失败: %w", err)
	}
	if srcID == dstID {
		return nil, errors.New("源库和目标库是同一 MySQL 实例")
	}
	full := j.Mode != "incremental" && !initialized
	incremental := j.Mode != "full"
	var srcCollation, dstCollation string
	for _, side := range []struct {
		db    *sql.DB
		name  string
		value *string
	}{{src, "源库", &srcCollation}, {dst, "目标库", &dstCollation}} {
		err := side.db.QueryRowContext(ctx, "SELECT DEFAULT_COLLATION_NAME FROM information_schema.SCHEMATA WHERE SCHEMA_NAME=?", j.Schema).Scan(side.value)
		if err != nil {
			return nil, fmt.Errorf("%s缺少可见的数据库 %s: %w", side.name, j.Schema, err)
		}
	}
	if full && srcCollation != dstCollation {
		return nil, errors.New("全量任务要求源库与目标库的默认排序规则一致")
	}
	source, err := c.tables(ctx, p.Source, j.Schema)
	if err != nil {
		return nil, err
	}
	target, err := c.tables(ctx, p.Target, j.Schema)
	if err != nil {
		return nil, err
	}
	sources, targets := map[string]catalogTable{}, map[string]catalogTable{}
	for _, t := range source {
		sources[t.Name] = t
	}
	for _, t := range target {
		targets[t.Name] = t
	}
	for _, t := range j.Tables {
		s, ok := sources[t]
		if !ok || s.Engine != "InnoDB" {
			return nil, fmt.Errorf("源表 %s 必须存在且使用 InnoDB", t)
		}
		d, exists := targets[t]
		if full {
			var names int
			if err := dst.QueryRowContext(ctx, "SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA=? AND LOWER(TABLE_NAME)=LOWER(?)", j.Schema, t).Scan(&names); err != nil {
				return nil, err
			}
			if names > 0 && !j.ReplaceFull {
				return nil, fmt.Errorf("目标已有同名对象 %s。全量只导入到尚未建表的目标库", t)
			}
		}
		if j.ReplaceFull {
			if exists && d.Engine != "InnoDB" {
				return nil, fmt.Errorf("目标表 %s 不是 InnoDB", t)
			}
			if err := verifyRefreshTable(ctx, p, j.Schema, t); err != nil {
				return nil, err
			}
		}
		if incremental && (s.PrimaryKey == "" || (!full && (!exists || d.Engine != "InnoDB" || d.PrimaryKey != s.PrimaryKey))) {
			return nil, fmt.Errorf("增量表 %s 需要源端主键，已有目标表的引擎和主键须与源端一致", t)
		}
		if incremental && !full {
			var count int
			if err := dst.QueryRowContext(ctx, "SELECT COUNT(*) FROM information_schema.TRIGGERS WHERE EVENT_OBJECT_SCHEMA=? AND EVENT_OBJECT_TABLE=?", j.Schema, t).Scan(&count); err != nil {
				return nil, err
			}
			if count > 0 {
				return nil, fmt.Errorf("目标表 %s 有触发器，需先确认并移除目标侧触发器", t)
			}
		}
	}
	if full {
		selected := map[string]bool{}
		for _, t := range j.Tables {
			selected[t] = true
		}
		rows, err := src.QueryContext(ctx, `SELECT TABLE_NAME, REFERENCED_TABLE_SCHEMA, REFERENCED_TABLE_NAME
FROM information_schema.KEY_COLUMN_USAGE WHERE TABLE_SCHEMA=? AND REFERENCED_TABLE_NAME IS NOT NULL`, j.Schema)
		if err != nil {
			return nil, err
		}
		defer rows.Close()
		for rows.Next() {
			var child, schema, parent string
			if err := rows.Scan(&child, &schema, &parent); err != nil {
				return nil, err
			}
			if selected[child] && (schema != j.Schema || !selected[parent]) {
				return nil, fmt.Errorf("表 %s 引用了 %s.%s，请一并选择同库父表", child, schema, parent)
			}
		}
		if err := rows.Err(); err != nil {
			return nil, err
		}
	}
	notes := []string{fmt.Sprintf("源和目标为不同实例，已检查 %d 张表", len(j.Tables))}
	if full {
		if j.ReplaceFull {
			notes = append(notes, "将先导入目标实例的临时库，再原子替换所选表；目标需额外的建库及换表权限")
		} else {
			notes = append(notes, "目标无同名对象；执行时会再次检查，保留现有数据")
		}
	}
	if incremental {
		var format, image string
		var enabled int
		if err := src.QueryRowContext(ctx, "SELECT @@log_bin, @@binlog_format, @@binlog_row_image").Scan(&enabled, &format, &image); err != nil {
			return nil, err
		}
		if enabled != 1 || format != "ROW" || image != "FULL" {
			return nil, errors.New("源库需要启用 ROW/FULL Binlog")
		}
		if j.File != "" && !initialized {
			if err := checkBinlog(ctx, src, j.File, j.Position); err != nil {
				return nil, err
			}
		}
		notes = append(notes, "主键及 Binlog 设置通过；增量阶段仅同步 DML")
	}
	return notes, nil
}

func checkBinlog(ctx context.Context, db *sql.DB, file string, pos int64) error {
	rows, err := db.QueryContext(ctx, "SHOW BINARY LOGS")
	if err != nil {
		return fmt.Errorf("无法核对 Binlog，检查 REPLICATION CLIENT 权限: %w", err)
	}
	defer rows.Close()
	cols, err := rows.Columns()
	if err != nil {
		return err
	}
	if len(cols) < 2 {
		return errors.New("无法读取 Binlog 文件清单")
	}
	for rows.Next() {
		var name string
		var size int64
		fields := make([]any, len(cols))
		fields[0], fields[1] = &name, &size
		var extra sql.RawBytes
		for i := 2; i < len(fields); i++ {
			fields[i] = &extra
		}
		if err := rows.Scan(fields...); err != nil {
			return err
		}
		if name == file && pos <= size {
			return nil
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	return errors.New("Binlog 文件已不存在或位点超出文件范围")
}

func quoted(name string) string { return "`" + name + "`" }

func compareDDL(ddl string) string {
	return autoIncrementOption.ReplaceAllString(ddl, "")
}

func redact(text string, p connectionPair) string {
	for _, secret := range []string{p.Source.Password, p.Target.Password} {
		if secret != "" {
			text = strings.ReplaceAll(text, secret, "[redacted]")
		}
	}
	return text
}

func envOr(name, fallback string) string {
	if value := os.Getenv(name); value != "" {
		return value
	}
	return fallback
}
