package main

import (
	"bytes"
	"context"
	"database/sql"
	"io"
	"math"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
)

func TestFloatSnapshotLiteral(t *testing.T) {
	column := preciseColumn{kind: "float"}
	for _, source := range []float32{math.MaxFloat32, math.Float32frombits(0x00800000), 12345678, -1.25, math.SmallestNonzeroFloat32} {
		literal, err := column.appendLiteral(nil, source)
		if err != nil {
			t.Fatal(err)
		}
		value, err := strconv.ParseFloat(string(literal), 64)
		if err != nil || math.Float32bits(float32(value)) != math.Float32bits(source) {
			t.Fatalf("%v encoded as %s, read as %v (%v)", source, literal, float32(value), err)
		}
	}
	if _, err := column.appendLiteral(nil, []byte("12345700")); err == nil {
		t.Fatal("text protocol FLOAT must not be accepted")
	}
}

type snapshotTestWriter struct {
	io.Writer
	beforeFirstWrite func() error
}

func (w *snapshotTestWriter) Write(p []byte) (int, error) {
	if w.beforeFirstWrite != nil {
		f := w.beforeFirstWrite
		w.beforeFirstWrite = nil
		if err := f(); err != nil {
			return 0, err
		}
	}
	return w.Writer.Write(p)
}

// Requires a disposable MySQL instance with Binlog enabled. Changes use two
// uniquely named schemas and are cleaned up even on assertion failure.
func TestMySQLPreciseSnapshotRoundTrip(t *testing.T) {
	dsn := os.Getenv("CDC_TEST_SNAPSHOT_MYSQL_DSN")
	if dsn == "" {
		t.Skip("set CDC_TEST_SNAPSHOT_MYSQL_DSN to a disposable MySQL instance")
	}
	cfg, err := mysql.ParseDSN(dsn)
	if err != nil {
		t.Fatal(err)
	}
	host, portText, err := net.SplitHostPort(cfg.Addr)
	if err != nil {
		t.Fatal(err)
	}
	port, err := strconv.Atoi(portText)
	if err != nil {
		t.Fatal(err)
	}
	e := endpoint{Host: host, Port: port, User: cfg.User, Password: cfg.Passwd}
	db, err := openDB(e)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	mustExec := func(q string, args ...any) {
		t.Helper()
		if _, err := db.ExecContext(ctx, q, args...); err != nil {
			t.Fatal(err)
		}
	}
	id := strconv.FormatInt(time.Now().UnixNano(), 36)
	src, dst := "snap_src_"+id, "snap_dst_"+id
	for _, schema := range []string{src, dst} {
		mustExec("CREATE DATABASE " + quoted(schema) + " DEFAULT CHARACTER SET utf8mb4")
		t.Cleanup(func() {
			c, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			cleanup, err := openDB(e)
			if err == nil {
				defer cleanup.Close()
				_, err = cleanup.ExecContext(c, "DROP DATABASE "+quoted(schema))
			}
			if err != nil {
				t.Error(err)
			}
		})
	}
	mustExec("CREATE TABLE " + quoted(src) + ".numbers (id INT PRIMARY KEY, f FLOAT, d DOUBLE, b BIT(64), raw_bytes VARBINARY(12), ds DECIMAL(30,10), js JSON, tm TIME(3), ts TIMESTAMP(6) NULL, g POINT, memo VARCHAR(30) CHARACTER SET latin1, hidden INT DEFAULT 0 INVISIBLE, derived DOUBLE AS (f + 1) STORED)")
	mustExec("CREATE TABLE " + quoted(src) + ".plain (id INT PRIMARY KEY, n BIGINT UNSIGNED)")
	mustExec("INSERT INTO " + quoted(src) + ".numbers (id,f,d,b,raw_bytes,ds,js,tm,ts,g,memo,hidden) VALUES " +
		"(8,3.4028234663852886e38,1.7976931348623157e308,b'1111111111111111111111111111111111111111111111111111111111111111',X'00275cFF',12345678901234567890.1234567890,'null','-838:59:59','2025-06-01 12:00:00.123456',ST_GeomFromText('POINT(10 12)',4326),_latin1 X'e9275c',42)," +
		"(9,1.1754943508222875e-38,2.2250738585072014e-308,NULL,X'',NULL,NULL,'-01:00:00.500',NULL,NULL,'',0)," +
		"(10,12345678,1.2345678901234568e16,0,NULL,0,'{\"text\":\"食\"}',NULL,NULL,POINT(1,2),NULL,0)," +
		"(11,NULL,NULL,1,X'00',0,'true','00:00:00',NULL,NULL,NULL,0)")
	mustExec("INSERT INTO " + quoted(src) + ".plain VALUES (1,18446744073709551615)")
	mustExec("SET SESSION sql_generate_invisible_primary_key=ON")
	mustExec("CREATE TABLE " + quoted(src) + ".generated_pk (v VARCHAR(32))")
	mustExec("INSERT INTO " + quoted(src) + ".generated_pk (my_row_id,v) VALUES (17,'gipk')")
	mustExec("SET SESSION sql_generate_invisible_primary_key=OFF")

	j := jobSpec{Schema: src, Tables: []string{"numbers", "plain", "generated_pk"}, Mode: "full-incremental"}
	if found, err := needsPreciseSnapshot(ctx, e, jobSpec{Schema: src, Tables: []string{"plain"}}); err != nil || found {
		t.Fatalf("integer-only selection unexpectedly uses precise export: %v, %v", found, err)
	}
	selectFloats := "SELECT id, CAST(f AS DOUBLE), d, HEX(b), HEX(raw_bytes), ds, js, tm, ts, HEX(g), HEX(memo), hidden, derived FROM "
	collect := func(selectSQL string) [][]any {
		t.Helper()
		rows, err := db.QueryContext(ctx, selectSQL)
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		names, err := rows.Columns()
		if err != nil {
			t.Fatal(err)
		}
		var result [][]any
		for rows.Next() {
			values, dest := make([]any, len(names)), make([]any, len(names))
			for i := range values {
				dest[i] = &values[i]
			}
			if err := rows.Scan(dest...); err != nil {
				t.Fatal(err)
			}
			result = append(result, values)
		}
		if err := rows.Err(); err != nil {
			t.Fatal(err)
		}
		return result
	}
	want := collect(selectFloats + quoted(src) + ".numbers ORDER BY id")
	posConn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	wantPos, err := preciseSnapshotPosition(ctx, posConn)
	posConn.Close()
	if err != nil {
		t.Fatal(err)
	}
	var dump bytes.Buffer
	writer := &snapshotTestWriter{Writer: &dump, beforeFirstWrite: func() error {
		// The writer first receives the header before any row is selected. A
		// different session can commit after unlock, yet both tables must read
		// from the snapshot corresponding to the earlier position.
		if _, err := db.ExecContext(ctx, "UPDATE "+quoted(src)+".plain SET n=7 WHERE id=1"); err != nil {
			return err
		}
		_, err := db.ExecContext(ctx, "UPDATE "+quoted(src)+".numbers SET f=42 WHERE id=8")
		return err
	}}
	if err := exportMySQLSnapshot(ctx, e, j, writer, io.Discard); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "snapshot.sql")
	if err := os.WriteFile(path, dump.Bytes(), 0600); err != nil {
		t.Fatal(err)
	}
	if pos, err := extractDumpPosition(path); err != nil || *pos != *wantPos {
		t.Fatalf("snapshot position: got %v (%v), want %v", pos, err, wantPos)
	}
	cfg.DBName, cfg.MultiStatements = dst, true
	target, err := sql.Open("mysql", cfg.FormatDSN())
	if err != nil {
		t.Fatal(err)
	}
	defer target.Close()
	if _, err := target.ExecContext(ctx, dump.String()); err != nil {
		t.Fatal(err)
	}
	if got := collect(selectFloats + quoted(dst) + ".numbers ORDER BY id"); !reflect.DeepEqual(got, want) {
		t.Fatalf("snapshot values differ:\nsource %v\ntarget %v", want, got)
	}
	if got := collect("SELECT CAST(n AS CHAR) FROM " + quoted(dst) + ".plain"); !reflect.DeepEqual(got, [][]any{{[]byte("18446744073709551615")}}) {
		t.Fatalf("plain table did not use the same read view: %v", got)
	}
	if got := collect("SELECT CAST(my_row_id AS CHAR), v FROM " + quoted(dst) + ".generated_pk"); !reflect.DeepEqual(got, [][]any{{[]byte("17"), []byte("gipk")}}) {
		t.Fatalf("generated invisible primary key was not copied: %v", got)
	}
}
