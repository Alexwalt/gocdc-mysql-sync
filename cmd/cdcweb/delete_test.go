package main

import (
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestDeleteComparisonRemovesDocumentsAndLegacyFiles(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("CDC_STORAGE_DRIVER", "sqlite")
	t.Setenv("CDC_STORAGE_SQLITE_PATH", filepath.Join(t.TempDir(), "metadata.db"))
	store, err := openDocumentStore()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.close() })
	m := &jobRunner{root: dir, store: store, comparisons: map[string]comparisonRun{}}
	run := comparisonRun{ID: "job-00000000000000000001", Name: "orders", Kind: "schema", State: "completed", CreatedAt: time.Now()}
	rows := []comparisonRow{{Table: "orders", Equal: true}}
	if err := m.saveComparisonRun(run); err != nil {
		t.Fatal(err)
	}
	if err := m.saveComparisonRows(run.ID, rows); err != nil {
		t.Fatal(err)
	}
	m.comparisons[run.ID] = run

	req := httptest.NewRequest("DELETE", "/comparisons/"+run.ID, nil)
	req.SetPathValue("id", run.ID)
	res := httptest.NewRecorder()
	m.deleteComparison(res, req)
	if res.Code != 204 {
		t.Fatalf("delete got %d: %s", res.Code, res.Body)
	}
	if _, exists := m.comparisons[run.ID]; exists {
		t.Fatal("comparison remained in memory")
	}
	found, err := store.get("comparison-runs", run.ID, new(comparisonRun))
	if err != nil || found {
		t.Fatalf("comparison document remained: found=%v err=%v", found, err)
	}
	found, err = store.get("comparison-rows", run.ID, new([]comparisonRow))
	if err != nil || found {
		t.Fatalf("comparison rows remained: found=%v err=%v", found, err)
	}
}

func TestDeleteNotification(t *testing.T) {
	n, err := newNotificationService(t.TempDir(), "http://console.example", nil)
	if err != nil {
		t.Fatal(err)
	}
	id := "job-00000000000000000001"
	item := notification{ID: id, Title: "复制完成", State: "sent", At: time.Now()}
	if err := n.save(item); err != nil {
		t.Fatal(err)
	}
	platform := &platform{notifier: n}
	req := httptest.NewRequest("DELETE", "/api/settings/dingtalk/"+id, nil)
	req.Header.Set("Origin", "http://console.example")
	req.SetPathValue("id", id)
	res := httptest.NewRecorder()
	platform.dingtalk(res, req, session{Admin: true})
	if res.Code != 204 {
		t.Fatalf("delete got %d: %s", res.Code, res.Body)
	}
	items, err := n.history()
	if err != nil || len(items) != 0 {
		t.Fatalf("history after delete: %v %v", items, err)
	}
}

func TestDeleteAccountAuthorization(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("CDC_STORAGE_DRIVER", "sqlite")
	t.Setenv("CDC_STORAGE_SQLITE_PATH", filepath.Join(t.TempDir(), "metadata.db"))
	store, err := openDocumentStore()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.close() })
	accounts, err := loadAccountsWithStore(dir, store)
	if err != nil {
		t.Fatal(err)
	}
	entry := platformAccount{ID: "passport-user", Name: "Passport User", Role: "viewer"}
	if err := accounts.save(entry); err != nil {
		t.Fatal(err)
	}
	platform := &platform{accounts: accounts}
	req := httptest.NewRequest("DELETE", "/api/settings/accounts/"+entry.ID, nil)
	req.Header.Set("Origin", "https://cdc.example.test")
	req.SetPathValue("id", entry.ID)
	res := httptest.NewRecorder()
	platform.accountsAPI(res, req, session{Admin: true, accountID: "local-admin"})
	if res.Code != 204 {
		t.Fatalf("delete got %d: %s", res.Code, res.Body)
	}
	found, err := store.get("accounts", entry.ID, new(platformAccount))
	if err != nil || found {
		t.Fatalf("authorization document remained: found=%v err=%v", found, err)
	}
	if accounts.role(entry.ID) != "" {
		t.Fatal("authorization remained in memory")
	}
}

func TestSQLiteDocumentPathDefaultsToStateDirectory(t *testing.T) {
	root := t.TempDir()
	t.Setenv("CDC_STORAGE_DRIVER", "sqlite")
	t.Setenv("CDC_RUNNER_STATE_DIR", root)
	t.Setenv("CDC_STORAGE_SQLITE_PATH", "")
	store, err := openOptionalDocumentStore()
	if err != nil {
		t.Fatal(err)
	}
	defer store.close()
	if _, err := os.Stat(filepath.Join(root, "gocdc.db")); err != nil {
		t.Fatalf("default SQLite file was not created: %v", err)
	}
}

func TestMySQLDocumentStoreRequiresDSN(t *testing.T) {
	t.Setenv("CDC_STORAGE_DRIVER", "mysql")
	t.Setenv("CDC_STORAGE_MYSQL_DSN", "")
	if _, err := openOptionalDocumentStore(); err == nil || !strings.Contains(err.Error(), "CDC_STORAGE_MYSQL_DSN") {
		t.Fatalf("unexpected MySQL DSN error: %v", err)
	}
}

func TestMySQLDocumentStoreRoundTrip(t *testing.T) {
	dsn := os.Getenv("CDC_TEST_STORAGE_MYSQL_DSN")
	if dsn == "" {
		t.Skip("set CDC_TEST_STORAGE_MYSQL_DSN to run MySQL metadata storage integration")
	}
	t.Setenv("CDC_STORAGE_DRIVER", "mysql")
	t.Setenv("CDC_STORAGE_MYSQL_DSN", dsn)
	store, err := openOptionalDocumentStore()
	if err != nil {
		t.Fatal(err)
	}
	defer store.close()

	type item struct {
		ID   string `json:"id"`
		Name string `json:"name"`
	}
	value := item{ID: "mysql-roundtrip", Name: "first"}
	if err := store.put("storage-integration", value.ID, value); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.delete("storage-integration", value.ID) })
	value.Name = "updated"
	if err := store.put("storage-integration", value.ID, value); err != nil {
		t.Fatal(err)
	}
	var got item
	found, err := store.get("storage-integration", value.ID, &got)
	if err != nil || !found || got.Name != "updated" {
		t.Fatalf("MySQL get returned found=%v value=%+v err=%v", found, got, err)
	}
	seen := 0
	if err := store.each("storage-integration", func(id string, _ []byte) error {
		seen++
		return nil
	}); err != nil || seen != 1 {
		t.Fatalf("MySQL each returned seen=%d err=%v", seen, err)
	}
	if err := store.delete("storage-integration", value.ID); err != nil {
		t.Fatal(err)
	}
	if found, err := store.get("storage-integration", value.ID, new(item)); found || err != nil {
		t.Fatalf("MySQL delete left document: found=%v err=%v", found, err)
	}
}
