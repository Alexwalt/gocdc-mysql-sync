package main

import (
	"bufio"
	"context"
	"database/sql"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/go-sql-driver/mysql"
)

func needsPreciseSnapshot(ctx context.Context, e endpoint, j jobSpec) (bool, error) {
	db, err := openDB(e)
	if err != nil {
		return false, err
	}
	defer db.Close()
	args := []any{j.Schema}
	for _, table := range j.Tables {
		args = append(args, table)
	}
	var found bool
	err = db.QueryRowContext(ctx, `
SELECT EXISTS(SELECT 1 FROM information_schema.COLUMNS
 WHERE TABLE_SCHEMA=? AND DATA_TYPE IN ('float','double') AND TABLE_NAME IN (`+
		strings.TrimSuffix(strings.Repeat("?,", len(j.Tables)), ",")+`))`, args...).Scan(&found)
	return found, err
}

// All selected tables share this connection and read view. For full + incremental,
// fence concurrent commits only while taking the read view and recording the position.
func writePreciseSnapshot(ctx context.Context, e endpoint, j jobSpec, dst io.Writer) error {
	db, err := openDB(e)
	if err != nil {
		return err
	}
	defer db.Close()
	conn, err := db.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()

	for _, stmt := range []string{
		"SET NAMES utf8mb4",
		"SET SESSION time_zone = '+00:00', sql_quote_show_create = 1, sql_mode = 'NO_AUTO_VALUE_ON_ZERO'",
		"SET SESSION TRANSACTION ISOLATION LEVEL REPEATABLE READ",
	} {
		if _, err := conn.ExecContext(ctx, stmt); err != nil {
			return err
		}
	}
	// MySQL versions before 8.0.30 have no GIPK visibility setting.
	if _, err := conn.ExecContext(ctx, "SET SESSION show_gipk_in_create_table_and_information_schema = ON"); err != nil && !mysqlErrorCode(err, 1193) {
		return err
	}

	pos, err := beginPreciseSnapshot(ctx, conn, j)
	if err != nil {
		return err
	}

	out := bufio.NewWriterSize(dst, 64<<10)
	if pos != nil {
		if _, err := fmt.Fprintf(out, "-- CHANGE REPLICATION SOURCE TO SOURCE_LOG_FILE='%s', SOURCE_LOG_POS=%d;\n", pos.File, pos.Position); err != nil {
			return err
		}
	}
	if _, err := out.WriteString("SET NAMES utf8mb4;\nSET SESSION time_zone = '+00:00', sql_mode = 'NO_AUTO_VALUE_ON_ZERO', foreign_key_checks = 0;\n"); err != nil {
		return err
	}
	if err := out.Flush(); err != nil {
		return err
	}
	for _, table := range j.Tables {
		if err := writePreciseTable(ctx, conn, j.Schema, table, out); err != nil {
			return fmt.Errorf("导出表 %s: %w", table, err)
		}
	}
	if err := out.Flush(); err != nil {
		return err
	}
	_, err = conn.ExecContext(ctx, "COMMIT")
	return err
}

// Bound the startup window so a metadata lock wait cannot indefinitely keep a
// global read lock open. Closing the dedicated connection also releases it.
func beginPreciseSnapshot(ctx context.Context, conn *sql.Conn, j jobSpec) (*checkpoint, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	var err error

	withPosition := j.Mode == "full-incremental"
	if withPosition {
		if _, err := conn.ExecContext(ctx, "FLUSH TABLES WITH READ LOCK"); err != nil {
			return nil, fmt.Errorf("锁定全量快照位点: %w", err)
		}
	}
	if _, err := conn.ExecContext(ctx, "START TRANSACTION WITH CONSISTENT SNAPSHOT, READ ONLY"); err != nil {
		return nil, err
	}
	var pos *checkpoint
	if withPosition {
		pos, err = preciseSnapshotPosition(ctx, conn)
		if err != nil {
			return nil, err
		}
	}
	// Acquire table metadata locks in the snapshot transaction before releasing
	// the global lock, so a concurrent DDL cannot change the exported layout.
	for _, table := range j.Tables {
		rows, err := conn.QueryContext(ctx, "SELECT 1 FROM "+quoted(j.Schema)+"."+quoted(table)+" LIMIT 0")
		if err != nil {
			return nil, fmt.Errorf("固定表 %s 的快照结构: %w", table, err)
		}
		if err := rows.Close(); err != nil {
			return nil, err
		}
	}
	if withPosition {
		if _, err := conn.ExecContext(ctx, "UNLOCK TABLES"); err != nil {
			return nil, err
		}
	}

	return pos, nil
}

func mysqlErrorCode(err error, code uint16) bool {
	var serverErr *mysql.MySQLError
	return errors.As(err, &serverErr) && serverErr.Number == code
}

func preciseSnapshotPosition(ctx context.Context, conn *sql.Conn) (*checkpoint, error) {
	rows, err := conn.QueryContext(ctx, "SHOW BINARY LOG STATUS")
	if mysqlErrorCode(err, 1064) {
		rows, err = conn.QueryContext(ctx, "SHOW MASTER STATUS")
	}
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	cols, err := rows.Columns()
	if err != nil {
		return nil, err
	}
	if len(cols) < 2 || !rows.Next() {
		if err := rows.Err(); err != nil {
			return nil, err
		}
		return nil, errors.New("源库未返回快照 Binlog 位点")
	}
	var pos checkpoint
	values := make([]any, len(cols))
	for i := range values {
		values[i] = new(sql.RawBytes)
	}
	values[0], values[1] = &pos.File, &pos.Position
	if err := rows.Scan(values...); err != nil {
		return nil, err
	}
	if !binlogName.MatchString(pos.File) || pos.Position < 4 || pos.Position > 4294967295 {
		return nil, errors.New("源库返回的快照 Binlog 位点无效")
	}
	return &pos, nil
}

type preciseColumn struct {
	name, kind, charset string
}

func preciseColumns(ctx context.Context, conn *sql.Conn, schema, table string) ([]preciseColumn, error) {
	rows, err := conn.QueryContext(ctx, `
SELECT COLUMN_NAME, DATA_TYPE, COALESCE(CHARACTER_SET_NAME,''), EXTRA
FROM information_schema.COLUMNS
WHERE TABLE_SCHEMA=? AND TABLE_NAME=?
ORDER BY ORDINAL_POSITION`, schema, table)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var columns []preciseColumn
	for rows.Next() {
		var col preciseColumn
		var extra string
		if err := rows.Scan(&col.name, &col.kind, &col.charset, &extra); err != nil {
			return nil, err
		}
		if strings.Contains(extra, "VIRTUAL GENERATED") || strings.Contains(extra, "STORED GENERATED") {
			continue
		}
		if col.charset != "" && !sqlIdentifier.MatchString(col.charset) {
			return nil, errors.New("源库返回的字符集名称无效")
		}
		columns = append(columns, col)
	}
	return columns, rows.Err()
}

func (c preciseColumn) identifier() string {
	return quoted(strings.ReplaceAll(c.name, "`", "``"))
}

func (c preciseColumn) projection() string {
	name := c.identifier()
	switch c.kind {
	case "float", "double":
		return name
	case "bit":
		return "CAST(" + name + " AS UNSIGNED)"
	case "geometry", "point", "linestring", "polygon", "multipoint", "multilinestring", "multipolygon", "geometrycollection":
		return "CONCAT(UNHEX(LPAD(HEX(ST_SRID(" + name + ")),8,'0')),ST_AsWKB(" + name + "))"
	default:
		// Binary strings keep raw bytes and avoid driver conversion of unsigned,
		// decimal, temporal (including zero dates), JSON and text values.
		return "CAST(" + name + " AS BINARY)"
	}
}

func appendSnapshotHex(dst, value []byte) []byte {
	dst = append(dst, "X'"...)
	dst = hex.AppendEncode(dst, value)
	return append(dst, '\'')
}

// The snapshot sets sql_mode without NO_BACKSLASH_ESCAPES before any INSERT.
func appendSnapshotString(dst, raw []byte) []byte {
	dst = append(dst, '\'')
	for _, b := range raw {
		switch b {
		case 0:
			dst = append(dst, '\\', '0')
		case '\n':
			dst = append(dst, '\\', 'n')
		case '\r':
			dst = append(dst, '\\', 'r')
		case 26:
			dst = append(dst, '\\', 'Z')
		case '\'', '\\':
			dst = append(dst, '\\', b)
		default:
			dst = append(dst, b)
		}
	}
	return append(dst, '\'')
}

func (c preciseColumn) appendLiteral(dst []byte, value any) ([]byte, error) {
	if value == nil {
		return append(dst, "NULL"...), nil
	}
	if c.kind == "float" || c.kind == "double" {
		var f float64
		switch v := value.(type) {
		case float32:
			f = float64(v)
		case float64:
			f = v
		default:
			return nil, errors.New("浮点列必须使用二进制协议读取")
		}
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return nil, errors.New("无法导出非有限浮点值")
		}
		// Print the promoted value as DOUBLE (scientific notation in MySQL).
		// On insertion into FLOAT the result rounds back to the original bits.
		return strconv.AppendFloat(dst, f, 'e', -1, 64), nil
	}
	if c.kind == "bit" {
		switch v := value.(type) {
		case uint64:
			return strconv.AppendUint(dst, v, 10), nil
		case int64:
			return strconv.AppendUint(dst, uint64(v), 10), nil
		// go-sql-driver/mysql represents large unsigned values as decimal bytes.
		case []byte:
			u, err := strconv.ParseUint(string(v), 10, 64)
			if err == nil {
				return strconv.AppendUint(dst, u, 10), nil
			}
		}
		return nil, errors.New("无法导出 BIT 值")
	}
	raw, ok := value.([]byte)
	if !ok {
		return nil, errors.New("无法读取列的二进制值")
	}
	switch c.kind {
	case "geometry", "point", "linestring", "polygon", "multipoint", "multilinestring", "multipolygon", "geometrycollection":
		if len(raw) < 5 {
			return nil, errors.New("无效的空间数据")
		}
		dst = appendSnapshotHex(append(dst, "ST_GeomFromWKB("...), raw[4:])
		dst = strconv.AppendUint(append(dst, ','), uint64(binary.BigEndian.Uint32(raw)), 10)
		return append(dst, ')'), nil
	case "json":
		return appendSnapshotString(dst, raw), nil
	}
	if c.charset == "utf8mb4" {
		return appendSnapshotString(dst, raw), nil
	}
	if c.charset != "" {
		dst = appendSnapshotHex(append(dst, "CONVERT("...), raw)
		dst = append(dst, " USING "...)
		dst = append(dst, c.charset...)
		return append(dst, ')'), nil
	}
	// MySQL interprets a bare hex literal numerically in a numeric column.
	// Convert scalar text first so integers, decimals and dates are parsed as text.
	switch c.kind {
	case "binary", "varbinary", "tinyblob", "blob", "mediumblob", "longblob":
		return appendSnapshotHex(dst, raw), nil
	default:
		return appendSnapshotString(dst, raw), nil
	}
}

func writePreciseTable(ctx context.Context, conn *sql.Conn, schema, table string, out *bufio.Writer) error {
	ref := quoted(schema) + "." + quoted(table)
	var name, ddl string
	if err := conn.QueryRowContext(ctx, "SHOW CREATE TABLE "+ref).Scan(&name, &ddl); err != nil {
		return err
	}
	if _, err := out.WriteString(ddl + ";\n"); err != nil {
		return err
	}
	columns, err := preciseColumns(ctx, conn, schema, table)
	if err != nil {
		return err
	}
	if len(columns) == 0 {
		return errors.New("找不到可写入的源列")
	}
	names, projections := make([]string, len(columns)), make([]string, len(columns))
	for i, col := range columns {
		names[i], projections[i] = col.identifier(), col.projection()
	}
	// Explicit prepare is required: QueryContext without bind args normally
	// uses the text protocol and rounds FLOAT before Go sees it.
	stmt, err := conn.PrepareContext(ctx, "SELECT "+strings.Join(projections, ",")+" FROM "+ref)
	if err != nil {
		return err
	}
	defer stmt.Close()
	readCtx, cancel := context.WithCancel(ctx)
	rows, err := stmt.QueryContext(readCtx)
	if err != nil {
		cancel()
		return err
	}
	defer rows.Close()
	// Cancel before closing unread rows when the destination fails. Otherwise
	// the driver drains the remaining table from the source on Rows.Close.
	defer cancel()

	prefix := "INSERT INTO " + quoted(table) + " (" + strings.Join(names, ",") + ") VALUES "
	batch := []byte(prefix)
	values, dest := make([]any, len(columns)), make([]any, len(columns))
	for i := range values {
		dest[i] = &values[i]
	}
	var tuple []byte
	flush := func() error {
		if len(batch) == len(prefix) {
			return nil
		}
		_, err := out.Write(append(batch, ';', '\n'))
		batch = batch[:len(prefix)]
		return err
	}
	for rows.Next() {
		if err := rows.Scan(dest...); err != nil {
			return err
		}
		tuple = append(tuple[:0], '(')
		for i, col := range columns {
			if i > 0 {
				tuple = append(tuple, ',')
			}
			tuple, err = col.appendLiteral(tuple, values[i])
			if err != nil {
				return fmt.Errorf("列 %q: %w", col.name, err)
			}
		}
		tuple = append(tuple, ')')
		if len(batch)+len(tuple) > 256<<10 {
			if err := flush(); err != nil {
				return err
			}
		}
		if len(batch) > len(prefix) {
			batch = append(batch, ',')
		}
		batch = append(batch, tuple...)
	}
	if err := rows.Err(); err != nil {
		return err
	}
	return flush()
}
