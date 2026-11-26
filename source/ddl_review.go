package source

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
)

// PendingDDL describes a selected binlog event stopped before target application.
type PendingDDL struct {
	File     string `json:"file"`
	Position int64  `json:"position"`
	Schema   string `json:"schema"`
	Table    string `json:"table"`
	SQL      string `json:"sql"`
}

func (p PendingDDL) Key() string {
	raw, _ := json.Marshal(p)
	hash := sha256.Sum256(raw)
	return hex.EncodeToString(hash[:])
}

func (s *Subscriber) reviewDDL(p PendingDDL) error {
	dir := s.cfg.DDLReviewDir
	if dir == "" {
		return nil
	}
	if approved, err := os.ReadFile(filepath.Join(dir, "approved-ddl")); err == nil && string(approved) == p.Key() {
		return nil
	}
	tmp, err := os.CreateTemp(dir, ".ddl-")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	defer tmp.Close()
	if err = json.NewEncoder(tmp).Encode(p); err != nil {
		return err
	}
	if err = tmp.Sync(); err != nil {
		return err
	}
	if err = tmp.Close(); err != nil {
		return err
	}
	if err = os.Rename(tmp.Name(), filepath.Join(dir, "pending-ddl.json")); err != nil {
		return err
	}
	return fmt.Errorf("结构变更待审批，停止在 %s:%d: %w", p.File, p.Position, errAwaitingDDL)
}

var errAwaitingDDL = errors.New("waiting for DDL approval")
