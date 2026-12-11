package main

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"github.com/alexwalt/gocdc-mysql-sync/recon"
	"github.com/alexwalt/gocdc-mysql-sync/source"
	"github.com/go-sql-driver/mysql"
)

var (
	errSchemaReview     = errors.New("waiting for schema review")
	autoIncrementOption = regexp.MustCompile(` AUTO_INCREMENT=[0-9]+([ ]|$)`)
	safeAddType         = regexp.MustCompile(`^(tinyint|smallint|mediumint|int|bigint)( unsigned)?$|^(varbinary|binary)\([0-9]+\)$|^(date|datetime|timestamp)(\([0-6]\))?$`)
	safeAddEvent        = regexp.MustCompile("(?i)^ALTER[[:space:]]+TABLE[[:space:]]+(?:[`a-zA-Z0-9_]+\\.)?[`a-zA-Z0-9_]+[[:space:]]+ADD(?:[[:space:]]+COLUMN)?[[:space:]]+(`?[a-zA-Z_][a-zA-Z0-9_]*`?)[[:space:]]+")
)

type schemaReview struct {
	Key        string             `json:"key"`
	Changes    []comparisonRow    `json:"changes"`
	SQL        []string           `json:"sql"`
	Pending    *source.PendingDDL `json:"pending,omitempty"`
	Compatible bool               `json:"compatible"`
	Manual     bool               `json:"manual"`
}

func loadPendingDDL(dir string) *source.PendingDDL {
	raw, err := os.ReadFile(filepath.Join(dir, "pending-ddl.json"))
	var p source.PendingDDL
	if err != nil || json.Unmarshal(raw, &p) != nil || p.File == "" || p.SQL == "" {
		return nil
	}
	if saved := readJobCheckpoint(dir); saved != nil && (saved.File > p.File || (saved.File == p.File && saved.Position >= p.Position)) {
		return nil
	}
	return &p
}

func schemaText(ctx context.Context, db *sql.DB, schema, table string) (string, error) {
	var ignored, text string
	err := db.QueryRowContext(ctx, "SHOW CREATE TABLE "+quoted(schema)+"."+quoted(table)).Scan(&ignored, &text)
	return text, err
}

func (mysqlConnector) compare(ctx context.Context, p connectionPair, j jobSpec, kind string) ([]comparisonRow, error) {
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
	var srcRecon, dstRecon *recon.DbSide
	keys := map[string]string{}
	if kind == "data" {
		rows, err := src.QueryContext(ctx, `SELECT c.TABLE_NAME,MAX(c.COLUMN_NAME)
FROM information_schema.KEY_COLUMN_USAGE c JOIN information_schema.COLUMNS x
 ON c.TABLE_SCHEMA=x.TABLE_SCHEMA AND c.TABLE_NAME=x.TABLE_NAME AND c.COLUMN_NAME=x.COLUMN_NAME
WHERE c.TABLE_SCHEMA=? AND c.CONSTRAINT_NAME='PRIMARY' GROUP BY c.TABLE_NAME
HAVING COUNT(*)=1 AND MAX(x.DATA_TYPE) IN ('tinyint','smallint','mediumint','int','bigint')`, j.Schema)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var table, key string
			if err := rows.Scan(&table, &key); err != nil {
				rows.Close()
				return nil, err
			}
			keys[table] = key
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return nil, err
		}
		if len(keys) > 0 {
			srcRecon, err = recon.NewDbSide(p.Source.Host, p.Source.Port, p.Source.User, p.Source.Password, "utf8mb4", "source", p.Source.TLS)
			if err != nil {
				return nil, err
			}
			defer srcRecon.Close()
			dstRecon, err = recon.NewDbSide(p.Target.Host, p.Target.Port, p.Target.User, p.Target.Password, "utf8mb4", "target", p.Target.TLS)
			if err != nil {
				return nil, err
			}
			defer dstRecon.Close()
			srcRecon, dstRecon = srcRecon.WithContext(ctx, time.Duration(j.CompareDelayMS)*time.Millisecond), dstRecon.WithContext(ctx, time.Duration(j.CompareDelayMS)*time.Millisecond)
		}
	}
	out := make([]comparisonRow, 0, len(j.Tables))
	for _, t := range j.Tables {
		row := comparisonRow{Table: t}
		switch kind {
		case "schema":
			row.Source, err = schemaText(ctx, src, j.Schema, t)
			if err == nil {
				row.Target, err = schemaText(ctx, dst, j.Schema, t)
				var mysqlErr *mysql.MySQLError
				row.TargetMissing = errors.As(err, &mysqlErr) && mysqlErr.Number == 1146
			}
			row.Equal = err == nil && compareDDL(row.Source) == compareDDL(row.Target)
		case "data":
			if key := keys[t]; key != "" {
				r := recon.ReconTable(srcRecon, dstRecon, j.Schema, t, key, recon.Options{Chunk: int64(j.CompareChunk), Drill: true, MaxDrill: 10, Page: 500})
				row.Source = fmt.Sprintf("%d 行", r.RowsSrc)
				row.Target = fmt.Sprintf("%d 行", r.RowsDst)
				row.Equal = r.Consistent && r.Error == ""
				row.RowDiffs = r.RowDiffs
				row.Note = fmt.Sprintf("%d 个分桶，%d 个差异", r.Buckets, r.DiffBuckets)
				if r.Error != "" {
					row.Note = redact(r.Error, p)
					row.Error = true
				}
				if len(r.SchemaDiff) > 0 {
					row.Note += "；列定义不同，指纹结果需结合结构对比"
				}
				if r.DrillCut {
					row.Note += "；仅展示部分差异主键"
				}
				out = append(out, row)
				continue
			}
			row.Note = "本表使用整表校验，差异主键定位适用于单列整数主键"
			row.Source, err = tableCounts(ctx, src, j.Schema, t)
			if err == nil {
				row.Target, err = tableCounts(ctx, dst, j.Schema, t)
			}
			row.Equal = err == nil && row.Source == row.Target
		default:
			return nil, errors.New("对比类型无效")
		}
		if err != nil {
			row.Note = redact(err.Error(), p)
			row.Error = true
		}
		out = append(out, row)
	}
	return out, nil
}

func tableCounts(ctx context.Context, db *sql.DB, schema, table string) (string, error) {
	var count int64
	var name, sum string
	ref := quoted(schema) + "." + quoted(table)
	if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+ref).Scan(&count); err != nil {
		return "", err
	}
	if err := db.QueryRowContext(ctx, "CHECKSUM TABLE "+ref+" EXTENDED").Scan(&name, &sum); err != nil {
		return "", err
	}
	return fmt.Sprintf("%d 行 · checksum %s", count, sum), nil
}

func (m *jobRunner) buildReview(ctx context.Context, job managedJob, p connectionPair) (schemaReview, error) {
	ctx, cancel := context.WithTimeout(ctx, 25*time.Second)
	defer cancel()
	result := schemaReview{Pending: loadPendingDDL(filepath.Join(m.root, job.ID))}
	rows, err := p.driver().compare(ctx, p, job.jobSpec, "schema")
	if err != nil {
		return result, err
	}
	for _, row := range rows {
		if row.Note != "" {
			return result, fmt.Errorf("无法对比表 %s: %s", row.Table, row.Note)
		}
		if !row.Equal {
			result.Changes = append(result.Changes, row)
		}
	}
	// Only propose append-only, nullable fields on otherwise identical tables.
	// Comments, defaults, indexes, foreign keys and destructive changes require manual review.
	if result.Pending != nil && !singleAddEvent(result.Pending.SQL) {
		result.Manual = true
	}
	for _, row := range result.Changes {
		sql, ok := suggestAppend(job.Schema, row, result.Pending)
		if !ok {
			if compatibleTargetColumn(job.Schema, row) {
				continue
			}
			result.Manual = true
			continue
		}
		result.SQL = append(result.SQL, sql)
	}
	if result.Manual {
		result.SQL = nil
	}
	result.Compatible = len(result.Changes) > 0 && !result.Manual && len(result.SQL) == 0
	canonical := append([]comparisonRow(nil), rows...)
	for i := range canonical {
		canonical[i].Source = compareDDL(canonical[i].Source)
		canonical[i].Target = compareDDL(canonical[i].Target)
	}
	raw, err := json.Marshal(struct {
		Rows    []comparisonRow
		Pending *source.PendingDDL
	}{canonical, result.Pending})
	if err != nil {
		return result, err
	}
	key := sha256.Sum256(raw)
	result.Key = hex.EncodeToString(key[:])
	return result, nil
}

func singleAddEvent(query string) bool {
	match := safeAddEvent.FindStringSubmatch(query)
	if len(match) != 2 {
		return false
	}
	tail := strings.TrimSuffix(strings.TrimSpace(query[len(match[0]):]), ";")
	tail = strings.TrimSpace(strings.ToLower(tail))
	tail = strings.TrimSuffix(tail, " default null")
	tail = strings.TrimSuffix(tail, " null")
	return safeAddType.MatchString(tail)
}

func suggestAppend(schema string, row comparisonRow, pending *source.PendingDDL) (string, bool) {
	srcLines := strings.Split(compareDDL(row.Source), "\n")
	dstLines := strings.Split(compareDDL(row.Target), "\n")
	if len(srcLines) != len(dstLines)+1 {
		return "", false
	}
	for i := 1; i < len(srcLines)-1; i++ {
		if !strings.HasPrefix(srcLines[i], "  `") {
			break
		}
		if strings.HasPrefix(srcLines[i-1], "  ") && !strings.HasPrefix(srcLines[i-1], "  `") {
			break
		}
		if strings.HasPrefix(srcLines[i+1], "  `") {
			continue
		}
		expected := append(append([]string(nil), srcLines[:i]...), srcLines[i+1:]...)
		if strings.Join(expected, "\n") != strings.Join(dstLines, "\n") {
			continue
		}
		line := strings.TrimSuffix(strings.TrimSpace(srcLines[i]), ",")
		end := strings.Index(line[1:], "`") + 1
		if end <= 1 {
			return "", false
		}
		name := line[1:end]
		kind := strings.TrimSuffix(strings.TrimSpace(line[end+1:]), " DEFAULT NULL")
		if !sqlIdentifier.MatchString(name) || !safeAddType.MatchString(kind) || !strings.HasSuffix(line, " DEFAULT NULL") {
			return "", false
		}
		if pending != nil {
			match := safeAddEvent.FindStringSubmatch(pending.SQL)
			if len(match) != 2 || pending.Table != row.Table || strings.Trim(match[1], "`") != name {
				return "", false
			}
		}
		return "ALTER TABLE " + quoted(schema) + "." + quoted(row.Table) + " ADD COLUMN " + line, true
	}
	return "", false
}

func compatibleTargetColumn(schema string, row comparisonRow) bool {
	row.Source, row.Target = row.Target, row.Source
	_, ok := suggestAppend(schema, row, nil)
	return ok
}

func (m *jobRunner) checkSchemaReview(ctx context.Context, job managedJob, p connectionPair) error {
	if !job.DDLReview {
		return nil
	}
	review, err := m.buildReview(ctx, job, p)
	if err != nil {
		return err
	}
	dir := filepath.Join(m.root, job.ID)
	approval, _ := os.ReadFile(filepath.Join(dir, "approved-schema"))
	if string(approval) == review.Key {
		return nil
	}
	if len(review.Changes) == 0 && review.Pending == nil {
		return nil
	}
	if err := m.transition(&job, "review", "schema"); err != nil {
		return err
	}
	return errSchemaReview
}

func (m *jobRunner) schemaApproval(w http.ResponseWriter, r *http.Request, job managedJob, p connectionPair, apply bool) {
	review, err := m.buildReview(r.Context(), job, p)
	if err != nil {
		fail(w, 409, redact(err.Error(), p))
		return
	}
	if !apply {
		respond(w, 200, review)
		return
	}
	var req struct {
		Key    string `json:"key"`
		Manual bool   `json:"manual"`
	}
	if json.NewDecoder(http.MaxBytesReader(w, r.Body, 2048)).Decode(&req) != nil {
		fail(w, 400, "无效审批请求")
		return
	}
	if req.Key != review.Key {
		fail(w, 409, "结构已变化，请重新查看差异")
		return
	}
	if review.Manual && !req.Manual {
		fail(w, 409, "请先通过 CloudDM 完成目标端变更")
		return
	}
	if req.Manual && len(review.Changes) != 0 && !review.Compatible {
		fail(w, 409, "仍有结构差异，请完成变更后重试")
		return
	}
	actor := r.Header.Get("X-CDC-Actor")
	record := func(sql, result string) error {
		job.Approvals = append(job.Approvals, schemaAudit{At: time.Now(), Actor: actor, SQL: sql, Result: result})
		if len(job.Approvals) > 50 {
			job.Approvals = job.Approvals[len(job.Approvals)-50:]
		}
		return m.save(job)
	}
	if !req.Manual && len(review.SQL) > 0 {
		target, err := openDB(p.Target)
		if err != nil {
			fail(w, 409, "无法连接目标库")
			return
		}
		defer target.Close()
		for _, stmt := range review.SQL {
			if _, err := target.ExecContext(r.Context(), stmt); err != nil {
				_ = record(stmt, "failed")
				fail(w, 409, "执行后仍需审批，请重新查看差异: "+redact(err.Error(), p))
				return
			}
			if err := record(stmt, "applied"); err != nil {
				fail(w, 500, "DDL 已执行，记录写入失败，请重新对比")
				return
			}
		}
	}
	verified, err := m.buildReview(r.Context(), job, p)
	if err != nil || (len(verified.Changes) != 0 && !verified.Compatible) {
		fail(w, 409, "结构复查仍有差异，任务保持暂停")
		return
	}
	dir := filepath.Join(m.root, job.ID)
	if verified.Pending != nil {
		if err = os.WriteFile(filepath.Join(dir, "approved-ddl"), []byte(verified.Pending.Key()), 0600); err != nil {
			fail(w, 500, "无法保存 Binlog 事件审批")
			return
		}
	}
	if err = os.WriteFile(filepath.Join(dir, "approved-schema"), []byte(verified.Key), 0600); err != nil {
		fail(w, 500, "无法保存结构审批")
		return
	}
	if req.Manual || len(review.SQL) == 0 {
		stmt := ""
		if review.Pending != nil {
			stmt = review.Pending.SQL
		}
		if err := record(stmt, "verified"); err != nil {
			fail(w, 500, "无法保存审核记录")
			return
		}
	}
	job.State, job.Phase = "stopped", "schema-approved"
	if err = m.save(job); err != nil {
		fail(w, 500, "无法保存任务状态")
		return
	}
	if err = m.startJob(job, time.Time{}); err != nil {
		fail(w, 409, err.Error())
		return
	}
	respond(w, 200, m.jobs[job.ID])
}
