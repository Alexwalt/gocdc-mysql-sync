package main

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

type testRobotTransport func(*http.Request) (*http.Response, error)

func (f testRobotTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestComparisonResultsAndSignedNotification(t *testing.T) {
	row := comparisonRow{Table: "orders", Source: "CREATE TABLE `orders` (\n  `id` int NOT NULL,\n  `memo` varchar(20) DEFAULT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB", Target: "CREATE TABLE `orders` (\n  `id` int NOT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB"}
	s := summarizeComparison("schema", []comparisonRow{row, {Table: "other", Equal: true}, {Table: "missing", Source: row.Source, Error: true}})
	if s.Equal != 1 || s.Different != 1 || s.Errors != 1 || s.Preview[0].Reason != "仅源端有列 memo" {
		t.Fatalf("bad comparison summary: %+v", s)
	}
	n, err := newNotificationService(t.TempDir(), "http://console.example", nil)
	if err != nil {
		t.Fatal(err)
	}
	n.config = notificationConfig{Enabled: true, Compare: true, Replication: true, Webhook: "https://oapi.dingtalk.com/robot/send?access_token=test", Secret: "SECfixtureonly"}
	n.client = &http.Client{Transport: testRobotTransport(func(r *http.Request) (*http.Response, error) {
		q := r.URL.Query()
		if r.URL.Host != "oapi.dingtalk.com" || q.Get("sign") == "" || q.Get("timestamp") == "" {
			t.Fatal("request is unsigned or has invalid host")
		}
		var body struct {
			Kind     string            `json:"msgtype"`
			Markdown map[string]string `json:"markdown"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Fatal(err)
		}
		for _, want := range []string{"有对象核对失败", "一致 1 张", "orders", "仅源端有列 memo", "/?comparison=job-00000000000000000001"} {
			if !strings.Contains(body.Markdown["text"], want) {
				t.Fatalf("report is missing %q", want)
			}
		}
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(`{"errcode":0}`))}, nil
	})}
	now := time.Now()
	n.comparison(comparisonRun{ID: "job-00000000000000000001", Name: "verify", Kind: "schema", State: "completed", Summary: s, CreatedAt: now, FinishedAt: &now})
	n.deliver()
	items, err := n.history()
	if err != nil || len(items) != 1 || items[0].State != "sent" {
		t.Fatalf("unexpected history %v %v", items, err)
	}
}

func TestEditingLimitsPreservesTheyArePersistedDuringTransition(t *testing.T) {
	root := t.TempDir()
	id := "job-00000000000000000002"
	if err := os.Mkdir(filepath.Join(root, id), 0700); err != nil {
		t.Fatal(err)
	}
	job := managedJob{ID: id, State: "running", Phase: "exporting", jobSpec: jobSpec{ReadMiB: 5, WriteMiB: 5, WriteConcurrency: 1}}
	m := &jobRunner{root: root, active: id, jobs: map[string]managedJob{id: job}}
	req := httptest.NewRequest("POST", "/jobs/"+id+"/limits", strings.NewReader(`{"read_mib":7,"write_mib":3,"write_concurrency":2}`))
	req.SetPathValue("id", id)
	req.SetPathValue("action", "limits")
	result := httptest.NewRecorder()
	m.jobAction(result, req)
	if result.Code != 200 || m.activeReadRate.Load() != 7<<20 || m.activeWriteRate.Load() != 3<<20 {
		t.Fatalf("live update failed: %s", result.Body)
	}
	if err := m.transition(&job, "running", "importing"); err != nil {
		t.Fatal(err)
	}
	saved := m.jobs[id]
	if saved.ReadMiB != 7 || saved.WriteMiB != 3 || saved.WriteConcurrency != 2 {
		t.Fatal("phase transition reverted the limit changes")
	}
}
