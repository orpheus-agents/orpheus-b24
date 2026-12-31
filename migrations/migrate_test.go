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
	for _, step := range []struct {
		direction string
		version   int
	}{
		{"up", 7}, {"up", 7}, {"down", 6}, {"down", 5}, {"down", 4}, {"down", 3}, {"down", 2}, {"down", 1}, {"down", 0}, {"up", 7},
	} {
		if err := Run(ctx, db, step.direction); err != nil {
			t.Fatal(step.direction, err)
		}
		var version int
		if err := db.QueryRow(ctx, "SELECT max(version_id) FROM goose_db_version WHERE is_applied").Scan(&version); err != nil || version != step.version {
			t.Fatalf("%s: version %d, want %d: %v", step.direction, version, step.version, err)
		}
		for name, since := range map[string]int{
			"b24_occupied_slots": 4, "b24_progress_parts": 5,
			"b24_delivery_order": 6, "b24_dialog_order": 6,
		} {
			var indexed bool
			if err := db.QueryRow(ctx, "SELECT EXISTS (SELECT FROM pg_index WHERE indexrelid=to_regclass($1) AND indisvalid)", name).Scan(&indexed); err != nil || indexed != (step.version >= since) {
				t.Fatalf("%s at version %d: valid=%t, err=%v", name, step.version, indexed, err)
			}
		}
		var columns int
		want := 0
		if step.version >= 2 {
			want += 2
		}
		if step.version >= 3 {
			want += 2
		}
		if step.version >= 7 {
			want++
		}
		if err := db.QueryRow(ctx, `SELECT count(*) FROM information_schema.columns
 WHERE table_schema=current_schema() AND table_name='b24_outbox'
 AND column_name IN ('agent_message_id','answer_order','mention_user_id','mention_name','rejected_attempts')`).Scan(&columns); err != nil || columns != want {
			t.Fatalf("delivery columns at version %d: %d, %v", step.version, columns, err)
		}
		for _, name := range []string{
			"b24_sources", "b24_dialogs", "b24_outbox", "b24_due", "b24_pending",
			"b24_replies", "b24_active", "b24_outbox_age", "b24_outbox_dependency",
		} {
			var exists bool
			if err := db.QueryRow(ctx, "SELECT to_regclass($1) IS NOT NULL", name).Scan(&exists); err != nil || exists != (step.version > 0) {
				t.Fatalf("%s: %s exists=%t: %v", step.direction, name, exists, err)
			}
		}
	}
}

func TestUpPreservesVersionedQueue(t *testing.T) {
	db := testPool(t)
	ctx := t.Context()
	if err := Run(ctx, db, "up"); err != nil {
		t.Fatal(err)
	}
	for range 6 {
		if err := Run(ctx, db, "down"); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := db.Exec(ctx, `INSERT INTO b24_sources(source,next_offset) VALUES ('bot',19);
 INSERT INTO b24_dialogs(source,id,state) VALUES ('bot','chat','{"Turn":2}');
 INSERT INTO b24_outbox(source,dialog,generation,kind,body,reply_id,command_id)
 VALUES ('bot','chat',0,'answer','one',1,0), ('bot','chat',0,'answer','two',0,0);`); err != nil {
		t.Fatal(err)
	}
	if err := Run(ctx, db, "up"); err != nil {
		t.Fatal(err)
	}
	var result string
	if err := db.QueryRow(ctx, `SELECT string_agg(seq||body, ',' ORDER BY seq) FROM b24_outbox o
 JOIN b24_dialogs d ON (d.source,d.id)=(o.source,o.dialog)
 JOIN b24_sources s ON s.source=d.source
 WHERE next_offset=19 AND state->>'Turn'='2' AND status='queued' AND answer_order IS NULL
 AND mention_user_id IS NULL AND mention_name IS NULL AND rejected_attempts=0`).Scan(&result); err != nil || result != "1one,2two" {
		t.Fatal(result, err)
	}
}
