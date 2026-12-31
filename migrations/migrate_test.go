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
	cfg.ConnConfig.RuntimeParams["lock_timeout"] = "500ms"
	cfg.MaxConns = max(cfg.MaxConns, 2)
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

func TestMigrationRoundTrip(t *testing.T) {
	db := testPool(t)
	ctx := t.Context()
	for _, direction := range []string{"up", "up", "down", "up"} {
		if err := Run(ctx, db, direction); err != nil {
			t.Fatal(direction, err)
		}
		for _, name := range []string{
			"b24_sources", "b24_dialogs", "b24_outbox", "b24_due", "b24_active",
			"b24_occupied_slots", "b24_delivery_order", "b24_dialog_order",
			"b24_progress_parts", "b24_replies", "b24_outbox_age", "b24_delivery_parts",
		} {
			var exists bool
			if err := db.QueryRow(ctx, "SELECT to_regclass($1) IS NOT NULL", name).Scan(&exists); err != nil || exists != (direction == "up") {
				t.Fatalf("%s: %s exists=%t: %v", direction, name, exists, err)
			}
		}
	}
}
