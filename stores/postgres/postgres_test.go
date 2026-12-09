package postgres

import (
	"errors"
	"os"
	"reflect"
	"testing"

	common "github.com/osiloke/gostore/common"
)

func TestNormalizeRowValues(t *testing.T) {
	in := map[string]interface{}{
		"id":      "run-1",
		"count":   3,
		"tags":    []interface{}{"INEC", "Test"},
		"meta":    map[string]interface{}{"a": 1},
		"empty":   nil,
		"raw":     []byte("bytes"),
		"message": "hello",
	}

	_, out, err := normalizeRowValues(in)
	if err != nil {
		t.Fatalf("normalizeRowValues: %v", err)
	}
	if out["id"] != "run-1" || out["count"] != 3 || out["message"] != "hello" || out["empty"] != nil {
		t.Errorf("unexpected scalar values: %+v", out)
	}
	if out["tags"] != `["INEC","Test"]` {
		t.Errorf("tags = %v (%T), want %q", out["tags"], out["tags"], `["INEC","Test"]`)
	}
	if out["meta"] != `{"a":1}` {
		t.Errorf("meta = %v (%T), want %q", out["meta"], out["meta"], `{"a":1}`)
	}
	if !reflect.DeepEqual(out["raw"], []byte("bytes")) {
		t.Errorf("raw = %v, want []byte(\"bytes\")", out["raw"])
	}
}

func TestDecodeScannedValue(t *testing.T) {
	if got := decodeScannedValue([]byte(`["INEC","Test"]`)); !reflect.DeepEqual(got, []interface{}{"INEC", "Test"}) {
		t.Errorf("decodeScannedValue(json array bytes) = %#v", got)
	}
	if got := decodeScannedValue(`{"k":"v"}`); !reflect.DeepEqual(got, map[string]interface{}{"k": "v"}) {
		t.Errorf("decodeScannedValue(json object string) = %#v", got)
	}
	if got := decodeScannedValue("plain text"); got != "plain text" {
		t.Errorf("decodeScannedValue(plain string) = %#v", got)
	}
}

func TestPostgresObjectStore_LiveCRUD(t *testing.T) {
	dsn := os.Getenv("TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("set TEST_POSTGRES_DSN to run live Postgres integration test")
	}

	store := NewPostgresObjectStore(dsn)
	defer store.Close()

	const tableName = "_gostore_pg_test_runs"
	if err := store.db.Exec(`
		DROP TABLE IF EXISTS ` + tableName + `;
		CREATE TABLE ` + tableName + ` (
			id TEXT PRIMARY KEY,
			hash TEXT,
			platform TEXT NOT NULL,
			status TEXT NOT NULL,
			tags JSONB NOT NULL DEFAULT '[]'::jsonb,
			written INTEGER NOT NULL DEFAULT 0
		);
	`).Error; err != nil {
		t.Fatalf("create test table: %v", err)
	}
	defer func() {
		_ = store.db.Exec(`DROP TABLE IF EXISTS ` + tableName)
	}()

	// 1. Get on empty table must return common.ErrNotFound (never nil).
	var missing map[string]interface{}
	if err := store.Get("nonexistent-id", tableName, &missing); !errors.Is(err, common.ErrNotFound) {
		t.Fatalf("Get(missing) err = %v, want common.ErrNotFound", err)
	}

	// 2. Save with JSONB slice field.
	row := map[string]interface{}{
		"id":       "run-1",
		"hash":     "h-1",
		"platform": "twitter",
		"status":   "running",
		"tags":     []interface{}{"INEC", "Test"},
		"written":  0,
	}
	if _, err := store.Save("run-1", tableName, row); err != nil {
		t.Fatalf("Save: %v", err)
	}

	// 3. Get round-trips multi-column row including decoded JSONB tags array.
	var fetched map[string]interface{}
	if err := store.Get("run-1", tableName, &fetched); err != nil {
		t.Fatalf("Get(run-1): %v", err)
	}
	if fetched["id"] != "run-1" || fetched["platform"] != "twitter" || fetched["status"] != "running" {
		t.Errorf("unexpected fetched row: %+v", fetched)
	}
	if !reflect.DeepEqual(fetched["tags"], []interface{}{"INEC", "Test"}) {
		t.Errorf("fetched tags = %#v, want []interface{}{\"INEC\", \"Test\"}", fetched["tags"])
	}

	// 4. Update existing row and verify ErrNotFound for missing ID.
	if err := store.Update("run-1", tableName, map[string]interface{}{
		"status":  "completed",
		"written": 3,
	}); err != nil {
		t.Fatalf("Update(run-1): %v", err)
	}
	if err := store.Update("missing-id", tableName, map[string]interface{}{"status": "failed"}); !errors.Is(err, common.ErrNotFound) {
		t.Fatalf("Update(missing-id) err = %v, want common.ErrNotFound", err)
	}

	// 5. FilterGet and GetByField.
	var byFilter map[string]interface{}
	if err := store.FilterGet(map[string]interface{}{"q": map[string]interface{}{"hash": "h-1"}}, tableName, &byFilter, nil); err != nil {
		t.Fatalf("FilterGet: %v", err)
	}
	if byFilter["status"] != "completed" {
		t.Errorf("FilterGet status = %v, want completed", byFilter["status"])
	}

	var byField map[string]interface{}
	if err := store.GetByField("hash", "h-1", tableName, &byField); err != nil {
		t.Fatalf("GetByField: %v", err)
	}
	if byField["id"] != "run-1" {
		t.Errorf("GetByField id = %v, want run-1", byField["id"])
	}

	// 6. Delete and confirm Get returns ErrNotFound again.
	if err := store.Delete("run-1", tableName); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	var afterDelete map[string]interface{}
	if err := store.Get("run-1", tableName, &afterDelete); !errors.Is(err, common.ErrNotFound) {
		t.Fatalf("Get(after delete) err = %v, want common.ErrNotFound", err)
	}
}
