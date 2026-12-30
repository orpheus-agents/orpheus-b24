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
		{"up", 1}, {"up", 1}, {"down", 0}, {"up", 1},
	} {
		if err := Run(ctx, db, step.direction); err != nil {
			t.Fatal(step.direction, err)
		}
		var version int
		if err := db.QueryRow(ctx, "SELECT max(version_id) FROM goose_db_version WHERE is_applied").Scan(&version); err != nil || version != step.version {
			t.Fatalf("%s: version %d, want %d: %v", step.direction, version, step.version, err)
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

// Keep the upgrade fixture identical to migrations/001.sql from tag v0.1.0.
func installV010(t *testing.T, db *pgxpool.Pool) {
	t.Helper()
	ctx := t.Context()
	schema, err := os.ReadFile("testdata/v0.1.0.sql")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(ctx, string(schema)); err != nil {
		t.Fatal(err)
	}
}

func TestIncompleteBaseline(t *testing.T) {
	db := testPool(t)
	installV010(t, db)
	ctx := t.Context()
	if _, err := db.Exec(ctx, "DROP INDEX b24_pending"); err != nil {
		t.Fatal(err)
	}
	if err := Run(ctx, db, "up"); err == nil || !strings.Contains(err.Error(), "incomplete v0.1.0") {
		t.Fatalf("expected incomplete schema error, got %v", err)
	}
}

func TestUpgradeFromV010(t *testing.T) {
	db := testPool(t)
	installV010(t, db)
	ctx := t.Context()
	if _, err := db.Exec(ctx, `
		INSERT INTO b24_sources(source,next_offset) VALUES ('bot',33);
		INSERT INTO b24_dialogs(source,id,state) VALUES ('bot','chat','{"History":[{"Text":"hello"}]}');
		INSERT INTO b24_outbox(source,dialog,generation,kind,body,reply_id,command_id,turn_no,template_id)
		VALUES ('bot','chat',2,'answer','first',1,0,9,'b7f2360e-339c-42ea-805a-1e54b667af7f');
		INSERT INTO b24_outbox(source,dialog,generation,kind,body,reply_id,command_id,previous_seq)
		SELECT source,dialog,generation,kind,'second',0,0,seq FROM b24_outbox;`); err != nil {
		t.Fatal(err)
	}
	// Keep ordinary writer locks on both indexed tables throughout adoption.
	writer, err := db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = writer.Rollback(ctx) }()
	if _, err := writer.Exec(ctx, `
		UPDATE b24_dialogs SET due = now() WHERE source = 'bot';
		UPDATE b24_outbox SET due = now() WHERE source = 'bot'`); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := Run(ctx, db, "up"); err != nil {
			t.Fatal(err)
		}
		var preserved bool
		err := db.QueryRow(ctx, `SELECT EXISTS (
			SELECT 1 FROM b24_sources s JOIN b24_dialogs d USING (source)
			JOIN b24_outbox a ON a.source=s.source AND a.dialog=d.id
			JOIN b24_outbox b ON b.previous_seq=a.seq
			WHERE s.next_offset=33 AND d.state #>> '{History,0,Text}'='hello'
			AND a.body='first' AND b.body='second' AND a.status='queued' AND b.status='queued'
			AND a.turn_no=9 AND a.template_id='b7f2360e-339c-42ea-805a-1e54b667af7f'
		) AND (SELECT count(*) FROM goose_db_version WHERE version_id=1 AND is_applied)=1`).Scan(&preserved)
		if err != nil || !preserved {
			t.Fatal("lost unversioned data or incorrect migration history", err)
		}
	}
}
