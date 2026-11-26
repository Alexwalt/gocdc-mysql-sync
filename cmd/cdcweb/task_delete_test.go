package main

import (
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
)

func TestTaskDeleteStateRules(t *testing.T) {
	t.Setenv("CDC_STORAGE_ENABLED", "0")
	root := t.TempDir()
	newJob := func(state string) managedJob {
		return managedJob{jobSpec: jobSpec{Mode: "incremental"}, ID: "job-00000000000000000001", State: state}
	}

	for _, state := range []string{"draft", "failed", "stopped", "interrupted", "completed", "archived"} {
		if !canDeleteJob(newJob(state), "") {
			t.Fatalf("state %q should be deletable", state)
		}
	}
	for _, state := range []string{"running", "starting", "stopping", "review"} {
		if canDeleteJob(newJob(state), "") {
			t.Fatalf("state %q should not be deletable", state)
		}
	}
	if canDeleteJob(newJob("stopped"), newJob("stopped").ID) {
		t.Fatal("active task should not be deletable")
	}

	m := &jobRunner{root: root, jobs: map[string]managedJob{"job-00000000000000000001": newJob("stopped")}}
	dir := filepath.Join(root, "job-00000000000000000001")
	if err := os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest("DELETE", "/jobs/job-00000000000000000001", nil)
	req.SetPathValue("id", "job-00000000000000000001")
	res := httptest.NewRecorder()
	m.deleteJob(res, req)
	if res.Code != 204 {
		t.Fatalf("stopped task delete got %d: %s", res.Code, res.Body)
	}
	if _, err := os.Stat(dir); !os.IsNotExist(err) {
		t.Fatalf("task directory remained: %v", err)
	}
	if _, exists := m.jobs["job-00000000000000000001"]; exists {
		t.Fatal("task remained in memory")
	}
}
