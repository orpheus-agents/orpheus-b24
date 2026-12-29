package migrations

import (
	"context"
	"os"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

// testPool gives each test a separate schema on a disposable database.
func testPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	url := os.Getenv("TEST_DATABASE_URL")
	if url == "" {
		t.Skip("requires a disposable PostgreSQL instance")
	}
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		t.Fatal(err)
	}
	schema := "test_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	cfg.ConnConfig.RuntimeParams["search_path"] = schema
	db, err := pgxpool.NewWithConfig(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(db.Close)
	if _, err = db.Exec(t.Context(), "CREATE SCHEMA "+schema); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if _, err := db.Exec(context.Background(), "DROP SCHEMA "+schema+" CASCADE"); err != nil {
			t.Error(err)
		}
	})
	return db
}

func TestMigrateTwice(t *testing.T) {
	db := testPool(t)
	ctx := t.Context()
	if err := Up(ctx, db); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(ctx, "insert into b24_sources(source,next_offset) values ('fixture', 33)"); err != nil {
		t.Fatal(err)
	}
	if err := Up(ctx, db); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(ctx, "SELECT turn_no FROM b24_outbox LIMIT 0"); err != nil {
		t.Fatal(err)
	}
	var offset int
	if err := db.QueryRow(ctx, "select next_offset from b24_sources where source='fixture'").Scan(&offset); err != nil || offset != 33 {
		t.Fatal("cursor lost", offset, err)
	}
}
