package postgres

import (
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"testing"

	embeddedpostgres "github.com/fergusstrange/embedded-postgres"
	gostoretesting "github.com/osiloke/gostore/testing"
)

var suiteTestTables = []string{
	"data_get",
	"data_batch_insert",
	"data_query",
	"data_update",
	"data_replace",
	"data_save",
	"data_delete",
	"data_filter_delete",
	"data_all_cursor",
	"data_getbyfield",
	"data_getbyfields",
	"data_batch_update",
	"data_since",
	"data_before",
	"data_all",
	"data_filter_getall",
	"data_filter_get",
	"data_filter_update",
	"data_filter_replace",
}

func getFreePort(t *testing.T) uint32 {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("find free port: %v", err)
	}
	defer ln.Close()
	return uint32(ln.Addr().(*net.TCPAddr).Port)
}

func startTestPostgresDSN(t *testing.T) string {
	t.Helper()
	if dsn := os.Getenv("TEST_POSTGRES_DSN"); dsn != "" {
		return dsn
	}
	port := getFreePort(t)
	tmpDir := t.TempDir()
	cfg := embeddedpostgres.DefaultConfig().
		Port(port).
		Username("postgres").
		Password("postgres").
		Database("postgres").
		RuntimePath(filepath.Join(tmpDir, "runtime")).
		DataPath(filepath.Join(tmpDir, "data")).
		Logger(io.Discard)

	pg := embeddedpostgres.NewDatabase(cfg)
	if err := pg.Start(); err != nil {
		t.Fatalf("start embedded postgres: %v", err)
	}
	t.Cleanup(func() {
		_ = pg.Stop()
	})
	return fmt.Sprintf("postgres://postgres:postgres@127.0.0.1:%d/postgres?sslmode=disable&TimeZone=UTC", port)
}

func TestPostgresStoreSuite(t *testing.T) {
	dsn := startTestPostgresDSN(t)
	db := NewPostgresObjectStore(dsn)
	t.Cleanup(func() {
		for _, tbl := range suiteTestTables {
			_ = db.db.Exec(fmt.Sprintf(`DROP TABLE IF EXISTS "%s"`, tbl))
		}
		db.Close()
	})

	for _, tbl := range suiteTestTables {
		ddl := fmt.Sprintf(`
			DROP TABLE IF EXISTS "%s";
			CREATE TABLE "%s" (
				id TEXT PRIMARY KEY,
				name TEXT,
				"Name" TEXT GENERATED ALWAYS AS (name) STORED,
				value INTEGER,
				count DOUBLE PRECISION,
				time TIMESTAMPTZ,
				tags JSONB,
				ix INTEGER
			);
		`, tbl, tbl)
		if err := db.db.Exec(ddl).Error; err != nil {
			t.Fatalf("create suite table %s: %v", tbl, err)
		}
	}

	// Basic CRUD
	t.Run("Test_Save", func(t *testing.T) { gostoretesting.Test_Save(t, db) })
	t.Run("Test_Get", func(t *testing.T) { gostoretesting.Test_Get(t, db) })
	t.Run("Test_Update", func(t *testing.T) { gostoretesting.Test_Update(t, db) })
	t.Run("Test_Replace", func(t *testing.T) { gostoretesting.Test_Replace(t, db) })
	t.Run("Test_Delete", func(t *testing.T) { gostoretesting.Test_Delete(t, db) })

	// Batch operations
	t.Run("Test_BatchInsert", func(t *testing.T) { gostoretesting.Test_BatchInsert(t, db) })
	t.Run("Test_BatchUpdate", func(t *testing.T) { gostoretesting.Test_BatchUpdate(t, db) })

	// Retrieval methods
	t.Run("Test_All", func(t *testing.T) { gostoretesting.Test_All(t, db) })
	t.Run("Test_AllCursor", func(t *testing.T) { gostoretesting.Test_AllCursor(t, db) })
	t.Run("Test_Since", func(t *testing.T) { gostoretesting.Test_Since(t, db) })
	t.Run("Test_Before", func(t *testing.T) { gostoretesting.Test_Before(t, db) })
	t.Run("Test_GetByField", func(t *testing.T) { gostoretesting.Test_GetByField(t, db) })
	t.Run("Test_GetByFieldsByField", func(t *testing.T) { gostoretesting.Test_GetByFieldsByField(t, db) })

	// Filtered operations
	t.Run("Test_Query", func(t *testing.T) { gostoretesting.Test_Query(t, db) })
	t.Run("Test_FilterGetAll", func(t *testing.T) { gostoretesting.Test_FilterGetAll(t, db) })
	t.Run("Test_FilterGet", func(t *testing.T) { gostoretesting.Test_FilterGet(t, db) })
	t.Run("Test_FilterUpdate", func(t *testing.T) { gostoretesting.Test_FilterUpdate(t, db) })
	t.Run("Test_FilterReplace", func(t *testing.T) { gostoretesting.Test_FilterReplace(t, db) })
	t.Run("Test_FilterDelete", func(t *testing.T) { gostoretesting.Test_FilterDelete(t, db) })
}
