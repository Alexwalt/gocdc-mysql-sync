package main

import (
	"path/filepath"
	"testing"
)

func TestSQLiteDocumentStoreRoundTrip(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("CDC_STORAGE_DRIVER", "sqlite")
	t.Setenv("CDC_STORAGE_SQLITE_PATH", filepath.Join(dir, "state.db"))
	store, err := openOptionalDocumentStore()
	if err != nil {
		t.Fatal(err)
	}
	defer store.close()

	type item struct {
		ID   string `json:"id"`
		Name string `json:"name"`
	}
	value := item{ID: "one", Name: "first"}
	if err := store.put("tests", value.ID, value); err != nil {
		t.Fatal(err)
	}
	value.Name = "updated"
	if err := store.put("tests", value.ID, value); err != nil {
		t.Fatal(err)
	}

	var got item
	found, err := store.get("tests", value.ID, &got)
	if err != nil || !found || got.Name != "updated" {
		t.Fatalf("get returned %v, %v, %+v", found, err, got)
	}
	seen := 0
	err = store.each("tests", func(id string, raw []byte) error {
		seen++
		if id != value.ID {
			t.Fatalf("unexpected id %s", id)
		}
		return nil
	})
	if err != nil || seen != 1 {
		t.Fatalf("each returned %v, %d", err, seen)
	}
	if err := store.delete("tests", value.ID); err != nil {
		t.Fatal(err)
	}
	if found, err := store.get("tests", value.ID, new(item)); found || err != nil {
		t.Fatalf("delete did not remove row: %v, %v", found, err)
	}
}

func TestUnsupportedStorageDriver(t *testing.T) {
	t.Setenv("CDC_STORAGE_DRIVER", "postgres")
	if _, err := openOptionalDocumentStore(); err == nil {
		t.Fatal("unsupported driver was accepted")
	}
}
