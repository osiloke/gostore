package postgres

import (
	"errors"
	"testing"

	common "github.com/osiloke/gostore/common"
)

func setupTransactionalTestStore(t *testing.T) *PostgresObjectStore {
	t.Helper()
	dsn := startTestPostgresDSN(t)
	store := NewPostgresObjectStore(dsn)
	t.Cleanup(func() {
		_ = store.db.Exec(`DROP TABLE IF EXISTS tx_claims; DROP TABLE IF EXISTS tx_audit`).Error
		store.Close()
	})
	if err := store.db.Exec(`
		CREATE TABLE tx_claims (
			id TEXT PRIMARY KEY,
			title TEXT
		);
		CREATE TABLE tx_audit (
			id TEXT PRIMARY KEY,
			action TEXT,
			target_id TEXT
		);
	`).Error; err != nil {
		t.Fatalf("create transactional tables: %v", err)
	}
	return store
}

func resetTransactionalTables(t *testing.T, store *PostgresObjectStore) {
	t.Helper()
	if err := store.db.Exec(`TRUNCATE tx_claims, tx_audit`).Error; err != nil {
		t.Fatalf("truncate transactional tables: %v", err)
	}
}

func TestPostgresObjectStoreWithTx(t *testing.T) {
	store := setupTransactionalTestStore(t)

	t.Run("commits writes across tables", func(t *testing.T) {
		resetTransactionalTables(t, store)

		err := store.WithTx(func(tx common.TxWriter) error {
			if _, err := tx.BatchInsert([]interface{}{
				map[string]interface{}{"id": "claim-1", "title": "Claim title"},
			}, "tx_claims", nil); err != nil {
				return err
			}
			if _, err := tx.BatchInsert([]interface{}{
				map[string]interface{}{"id": "audit-1", "action": "claims.created", "target_id": "claim-1"},
			}, "tx_audit", nil); err != nil {
				return err
			}
			return nil
		})
		if err != nil {
			t.Fatalf("WithTx: %v", err)
		}

		var claim map[string]interface{}
		if err := store.Get("claim-1", "tx_claims", &claim); err != nil {
			t.Fatalf("Get claim: %v", err)
		}
		if claim["title"] != "Claim title" {
			t.Errorf("claim title = %v, want Claim title", claim["title"])
		}
		var audit map[string]interface{}
		if err := store.Get("audit-1", "tx_audit", &audit); err != nil {
			t.Fatalf("Get audit: %v", err)
		}
		if audit["action"] != "claims.created" || audit["target_id"] != "claim-1" {
			t.Errorf("audit row = %+v", audit)
		}
	})

	t.Run("rolls back on insert error", func(t *testing.T) {
		resetTransactionalTables(t, store)

		err := store.WithTx(func(tx common.TxWriter) error {
			if _, err := tx.BatchInsert([]interface{}{
				map[string]interface{}{"id": "claim-1", "title": "Should rollback"},
			}, "tx_claims", nil); err != nil {
				return err
			}
			_, err := tx.BatchInsert([]interface{}{
				map[string]interface{}{"id": "audit-1", "action": "claims.created"},
			}, "tx_missing_table", nil)
			return err
		})
		if err == nil {
			t.Fatal("WithTx err = nil, want insert error")
		}

		var claim map[string]interface{}
		if err := store.Get("claim-1", "tx_claims", &claim); !errors.Is(err, common.ErrNotFound) {
			t.Fatalf("claim after rollback err = %v, want common.ErrNotFound", err)
		}
	})

	t.Run("rolls back delete and insert", func(t *testing.T) {
		resetTransactionalTables(t, store)

		if _, err := store.BatchInsert([]interface{}{
			map[string]interface{}{"id": "claim-1", "title": "Existing claim"},
		}, "tx_claims", nil); err != nil {
			t.Fatalf("seed claim: %v", err)
		}

		wantErr := errors.New("audit insert failed")
		err := store.WithTx(func(tx common.TxWriter) error {
			if err := tx.FilterDelete(map[string]interface{}{"id": "claim-1"}, "tx_claims", nil); err != nil {
				return err
			}
			if _, err := tx.BatchInsert([]interface{}{
				map[string]interface{}{"id": "audit-1", "action": "claims.deleted", "target_id": "claim-1"},
			}, "tx_audit", nil); err != nil {
				return err
			}
			return wantErr
		})
		if !errors.Is(err, wantErr) {
			t.Fatalf("WithTx err = %v, want %v", err, wantErr)
		}

		var claim map[string]interface{}
		if err := store.Get("claim-1", "tx_claims", &claim); err != nil {
			t.Fatalf("claim should still exist after rollback: %v", err)
		}
		var audit map[string]interface{}
		if err := store.Get("audit-1", "tx_audit", &audit); !errors.Is(err, common.ErrNotFound) {
			t.Fatalf("audit after rollback err = %v, want common.ErrNotFound", err)
		}
	})

	t.Run("commits delete and insert", func(t *testing.T) {
		resetTransactionalTables(t, store)

		if _, err := store.BatchInsert([]interface{}{
			map[string]interface{}{"id": "claim-1", "title": "To delete"},
		}, "tx_claims", nil); err != nil {
			t.Fatalf("seed claim: %v", err)
		}

		err := store.WithTx(func(tx common.TxWriter) error {
			if err := tx.FilterDelete(map[string]interface{}{"id": "claim-1"}, "tx_claims", nil); err != nil {
				return err
			}
			_, err := tx.BatchInsert([]interface{}{
				map[string]interface{}{"id": "audit-1", "action": "claims.deleted", "target_id": "claim-1"},
			}, "tx_audit", nil)
			return err
		})
		if err != nil {
			t.Fatalf("WithTx: %v", err)
		}

		var claim map[string]interface{}
		if err := store.Get("claim-1", "tx_claims", &claim); !errors.Is(err, common.ErrNotFound) {
			t.Fatalf("claim after delete err = %v, want common.ErrNotFound", err)
		}
		var audit map[string]interface{}
		if err := store.Get("audit-1", "tx_audit", &audit); err != nil {
			t.Fatalf("Get audit: %v", err)
		}
	})

	t.Run("requires callback", func(t *testing.T) {
		if err := store.WithTx(nil); err == nil {
			t.Fatal("WithTx(nil) err = nil, want error")
		}
	})
}
