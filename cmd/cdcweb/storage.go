package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	_ "modernc.org/sqlite"
)

const documentSchema = `CREATE TABLE IF NOT EXISTS platform_documents (
	collection VARCHAR(100) NOT NULL,
	document_id VARCHAR(128) NOT NULL,
	document LONGTEXT NOT NULL,
	updated_at TIMESTAMP NOT NULL,
	PRIMARY KEY (collection, document_id)
)`

type documentStore struct {
	db *sql.DB
}

func openDocumentStore() (*documentStore, error) {
	driver := strings.ToLower(strings.TrimSpace(os.Getenv("CDC_STORAGE_DRIVER")))
	if driver == "" {
		driver = "sqlite"
	}
	if driver != "sqlite" && driver != "mysql" {
		return nil, errors.New("CDC_STORAGE_DRIVER only supports sqlite and mysql")
	}
	dsn := ""
	switch driver {
	case "sqlite":
		path := strings.TrimSpace(os.Getenv("CDC_STORAGE_SQLITE_PATH"))
		if path == "" {
			root := os.Getenv("CDC_RUNNER_STATE_DIR")
			if root == "" {
				return nil, errors.New("sqlite storage requires CDC_STORAGE_SQLITE_PATH or CDC_RUNNER_STATE_DIR")
			}
			path = filepath.Join(root, "gocdc.db")
		}
		if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
			return nil, err
		}
		dsn = "file:" + path + "?_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)"
	case "mysql":
		dsn = strings.TrimSpace(os.Getenv("CDC_STORAGE_MYSQL_DSN"))
		if strings.HasPrefix(dsn, "mysql://") {
			value, err := url.Parse(dsn)
			if err != nil {
				return nil, fmt.Errorf("invalid CDC_STORAGE_MYSQL_DSN: %w", err)
			}
			dsn = value.String()[len("mysql://"):]
		}
		if dsn == "" {
			return nil, errors.New("mysql storage requires CDC_STORAGE_MYSQL_DSN")
		}
	}
	db, err := sql.Open(driver, dsn)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(4)
	db.SetMaxIdleConns(4)
	db.SetConnMaxIdleTime(5 * time.Minute)
	db.SetConnMaxLifetime(time.Hour)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("connect %s storage: %w", driver, err)
	}
	if _, err := db.ExecContext(ctx, documentSchema); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("initialize %s storage: %w", driver, err)
	}
	return &documentStore{db: db}, nil
}

func openOptionalDocumentStore() (*documentStore, error) {
	if os.Getenv("CDC_STORAGE_ENABLED") == "0" {
		return nil, nil
	}
	store, err := openDocumentStore()
	if err != nil {
		return nil, err
	}
	return store, nil
}

func (s *documentStore) put(collection, id string, value any) error {
	if s == nil {
		return errors.New("document store is not configured")
	}
	raw, err := json.Marshal(value)
	if err != nil {
		return err
	}
	const query = `INSERT INTO platform_documents(collection, document_id, document, updated_at)
		VALUES(?,?,?,?)
		ON DUPLICATE KEY UPDATE document=VALUES(document), updated_at=VALUES(updated_at)`
	if _, err := s.db.Exec(query, collection, id, string(raw), time.Now().UTC()); err == nil {
		return nil
	} else if !isMySQLSyntaxError(err) {
		return err
	}
	const upsert = `INSERT INTO platform_documents(collection, document_id, document, updated_at)
		VALUES(?,?,?,?)
		ON CONFLICT(collection, document_id)
		DO UPDATE SET document=excluded.document, updated_at=excluded.updated_at`
	_, err = s.db.Exec(upsert, collection, id, string(raw), time.Now().UTC())
	return err
}

func isMySQLSyntaxError(err error) bool {
	// MySQL rejects SQLite's ON CONFLICT syntax with error 1064. The portable
	// MySQL upsert is attempted only after that specific statement fails.
	return err != nil && strings.Contains(strings.ToLower(err.Error()), "syntax error")
}

func (s *documentStore) get(collection, id string, value any) (bool, error) {
	if s == nil {
		return false, nil
	}
	var raw string
	err := s.db.QueryRow(`SELECT document FROM platform_documents WHERE collection=? AND document_id=?`,
		collection, id).Scan(&raw)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, json.Unmarshal([]byte(raw), value)
}

func (s *documentStore) delete(collection, id string) error {
	if s == nil {
		return nil
	}
	_, err := s.db.Exec(`DELETE FROM platform_documents WHERE collection=? AND document_id=?`, collection, id)
	return err
}

func (s *documentStore) each(collection string, fn func(id string, raw []byte) error) error {
	if s == nil {
		return nil
	}
	rows, err := s.db.Query(`SELECT document_id, document FROM platform_documents WHERE collection=?`, collection)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var id, raw string
		if err := rows.Scan(&id, &raw); err != nil {
			return err
		}
		if err := fn(id, []byte(raw)); err != nil {
			return err
		}
	}
	return rows.Err()
}

func (s *documentStore) close() error {
	if s == nil || s.db == nil {
		return nil
	}
	return s.db.Close()
}
