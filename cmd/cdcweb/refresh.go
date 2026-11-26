package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log"
	"strings"
	"time"
)

// Refresh is limited to independent InnoDB tables. The selected names move in
// one atomic RENAME TABLE; originals stay available if the swap fails.
func verifyRefreshTable(ctx context.Context, p connectionPair, schema, table string) error {
	for _, side := range []endpoint{p.Source, p.Target} {
		db, err := openDB(side)
		if err != nil {
			return err
		}
		var checks int
		err = db.QueryRowContext(ctx, `
SELECT
 (SELECT COUNT(*) FROM information_schema.KEY_COLUMN_USAGE
  WHERE REFERENCED_TABLE_NAME IS NOT NULL AND
   ((TABLE_SCHEMA=? AND TABLE_NAME=?) OR (REFERENCED_TABLE_SCHEMA=? AND REFERENCED_TABLE_NAME=?)))+
 (SELECT COUNT(*) FROM information_schema.TRIGGERS WHERE EVENT_OBJECT_SCHEMA=? AND EVENT_OBJECT_TABLE=?)+
 (SELECT COUNT(*) FROM information_schema.INNODB_FOREIGN WHERE LOWER(FOR_NAME)=LOWER(?) OR LOWER(REF_NAME)=LOWER(?))`,
			schema, table, schema, table, schema, table, schema+"/"+table, schema+"/"+table).Scan(&checks)
		db.Close()
		if err != nil {
			return err
		}
		if checks > 0 {
			return fmt.Errorf("表 %s 有外键或触发器，不能使用自动覆盖", table)
		}
	}
	return nil
}

func createRefreshStage(ctx context.Context, p connectionPair, j managedJob) (string, error) {
	db, err := openDB(p.Target)
	if err != nil {
		return "", err
	}
	defer db.Close()
	var collation string
	if err = db.QueryRowContext(ctx, "SELECT DEFAULT_COLLATION_NAME FROM information_schema.SCHEMATA WHERE SCHEMA_NAME=?", j.Schema).Scan(&collation); err != nil {
		return "", err
	}
	if !sqlIdentifier.MatchString(collation) {
		return "", errors.New("目标数据库排序规则无效")
	}
	id, err := randomJobID()
	if err != nil {
		return "", err
	}
	stage := "_gocdc_swap_" + strings.TrimPrefix(id, "job-")
	if _, err = db.ExecContext(ctx, "CREATE DATABASE "+quoted(stage)+" COLLATE "+quoted(collation)); err != nil {
		return "", err
	}
	return stage, nil
}

func swapRefreshTables(ctx context.Context, p connectionPair, j managedJob, stage string) error {
	db, err := openDB(p.Target)
	if err != nil {
		return err
	}
	defer db.Close()
	moves := []string{}
	for _, t := range j.Tables {
		if err := verifyRefreshTable(ctx, p, j.Schema, t); err != nil {
			return err
		}
		var kind, engine string
		err := db.QueryRowContext(ctx, `SELECT COALESCE(TABLE_TYPE,''),COALESCE(ENGINE,'') FROM information_schema.TABLES WHERE TABLE_SCHEMA=? AND TABLE_NAME=?`, j.Schema, t).Scan(&kind, &engine)
		if err == nil {
			if kind != "BASE TABLE" || engine != "InnoDB" {
				return fmt.Errorf("目标 %s 不是 InnoDB 表", t)
			}
			moves = append(moves, quoted(j.Schema)+"."+quoted(t)+" TO "+quoted(stage)+"."+quoted("_old_"+strings.TrimPrefix(stage, "_gocdc_swap_")+"_"+fmt.Sprint(len(moves))))
		} else if !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		moves = append(moves, quoted(stage)+"."+quoted(t)+" TO "+quoted(j.Schema)+"."+quoted(t))
	}
	if _, err = db.ExecContext(ctx, "RENAME TABLE "+strings.Join(moves, ", ")); err != nil {
		return fmt.Errorf("原子换表未确认，请检查暂存库 %s: %w", stage, err)
	}
	return nil
}

func cleanupRefreshStage(p connectionPair, stage string) {
	if !strings.HasPrefix(stage, "_gocdc_swap_") || !sqlIdentifier.MatchString(stage) {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	db, err := openDB(p.Target)
	if err == nil {
		defer db.Close()
		_, err = db.ExecContext(ctx, "DROP DATABASE "+quoted(stage))
	}
	if err != nil {
		log.Printf("retained refresh stage %q for manual cleanup", stage)
	}
}
