package main

import (
	"bytes"
	"context"
	"errors"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/alexwalt/gocdc-mysql-sync/source"
)

func TestScheduleSlotsAndReplacement(t *testing.T) {
	created := time.Date(2026, 11, 25, 19, 0, 0, 0, chinaTime)
	now := created.Add(8 * time.Hour)
	s := taskSchedule{Mode: "daily", Time: "02:45", Duration: 30}
	if got := s.due(now, created); got.Hour() != 2 || got.Minute() != 45 {
		t.Fatalf("wrong daily slot %s", got)
	}
	if err := s.validate("full", false); err == nil {
		t.Fatal("destructive recurring refresh requires explicit replacement")
	}
	if err := s.validate("full", true); err != nil {
		t.Fatal(err)
	}
	s = taskSchedule{Mode: "interval", Interval: 20, Duration: 10}
	if got := s.due(created.Add(25*time.Minute), created); !got.Equal(created.Add(20 * time.Minute)) {
		t.Fatal(got)
	}
	if got := s.due(created.Add(31*time.Minute), created); !got.IsZero() {
		t.Fatal(got)
	}
}

func TestSchemaApprovalOnlyProposesSafeAppend(t *testing.T) {
	target := "CREATE TABLE `items` (\n  `id` int NOT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB"
	sourceDDL := strings.Replace(target, "  PRIMARY KEY", "  `flag` int DEFAULT NULL,\n  PRIMARY KEY", 1)
	row := comparisonRow{Table: "items", Source: sourceDDL, Target: target}
	event := &source.PendingDDL{Table: "items", SQL: "ALTER TABLE items ADD COLUMN flag INT NULL"}
	stmt, ok := suggestAppend("staging", row, event)
	if !ok || stmt != "ALTER TABLE `staging`.`items` ADD COLUMN `flag` int DEFAULT NULL" {
		t.Fatalf("%q %v", stmt, ok)
	}
	event.SQL = "ALTER TABLE items ADD COLUMN other INT NULL"
	if _, ok := suggestAppend("staging", row, event); ok {
		t.Fatal("accepted structure unrelated to the pending event")
	}
	for _, ddl := range []string{"TRUNCATE TABLE items", "ALTER TABLE items ADD COLUMN flag INT NOT NULL", "ALTER TABLE items ADD COLUMN flag INT NULL, DROP INDEX v"} {
		if singleAddEvent(ddl) {
			t.Fatalf("unsafe auto approval: %s", ddl)
		}
	}
	row.Source, row.Target = row.Target, row.Source
	if !compatibleTargetColumn("staging", row) {
		t.Fatal("target-only nullable addition should remain compatible")
	}
}

func TestManagedPermissionsEnforced(t *testing.T) {
	const origin = "https://console.example"
	a := &authService{origin: origin, sessions: map[string]session{
		"readonly": {expires: time.Now().Add(time.Minute)},
		"operator": {Operator: true, expires: time.Now().Add(time.Minute)},
	}}
	handler := newServer(a, nil, &platform{})
	for _, tt := range []struct{ method, path, cookie string }{
		{"POST", "/api/managed/jobs", "readonly"},
		{"GET", "/api/managed/jobs/job-x/logs", "readonly"},
		{"POST", "/api/managed/comparisons", "readonly"},
		{"POST", "/api/managed/data-sources", "operator"},
		{"POST", "/api/managed/jobs/job-x/approve", "operator"},
		{"POST", "/api/settings/oidc/save", "operator"},
	} {
		req := httptest.NewRequest(tt.method, tt.path, nil)
		req.Header.Set("Origin", origin)
		req.Header.Set("Cookie", sessionCookie+"="+tt.cookie)
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, req)
		if w.Code != 403 {
			t.Fatalf("%s %s: %d", tt.cookie, tt.path, w.Code)
		}
	}
}

func TestPacedWriterHonorsCancelAndByteCap(t *testing.T) {
	dst := new(bytes.Buffer)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	w := &pacedWriter{ctx: ctx, target: dst, rate: 1, remaining: 8}
	if _, err := w.Write([]byte("abc")); !errors.Is(err, context.Canceled) || dst.Len() != 0 {
		t.Fatalf("wrote after cancellation: %v", err)
	}
	w = &pacedWriter{ctx: context.Background(), target: dst, remaining: 2}
	if _, err := w.Write([]byte("abc")); err == nil || dst.Len() != 0 {
		t.Fatalf("exceeded cap: %v", err)
	}
}
