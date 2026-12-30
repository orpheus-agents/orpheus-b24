package migrations

import (
	"context"
	"errors"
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

func requireRejectedBaseline(t *testing.T, db *pgxpool.Pool) {
	t.Helper()
	ctx := t.Context()
	if err := Run(ctx, db, "up"); !errors.Is(err, ErrIncompleteBaseline) {
		t.Errorf("expected incomplete schema error, got %v", err)
	}
	var applied bool
	if err := db.QueryRow(ctx, "SELECT EXISTS (SELECT FROM goose_db_version WHERE version_id=1 AND is_applied)").Scan(&applied); err != nil || applied {
		t.Errorf("version 1 applied=%t, err=%v", applied, err)
	}
}

func TestIncompleteBaseline(t *testing.T) {
	const dropDialogKey = "ALTER TABLE b24_dialogs DROP CONSTRAINT b24_dialogs_pkey CASCADE"
	for _, change := range []string{
		"ALTER TABLE b24_sources ADD UNIQUE (source) DEFERRABLE",
		"ALTER TABLE b24_dialogs ADD UNIQUE (source, id) DEFERRABLE",
		"ALTER TABLE b24_dialogs ADD EXCLUDE USING btree (id WITH =) DEFERRABLE",
		"ALTER TABLE b24_dialogs ALTER COLUMN due TYPE text USING due::text",
		"ALTER TABLE b24_sources ALTER COLUMN next_offset TYPE integer",
		"ALTER TABLE b24_outbox ALTER COLUMN template_id TYPE text USING template_id::text",
		"ALTER TABLE b24_outbox ALTER COLUMN body TYPE varchar(10)",
		"ALTER TABLE b24_outbox ALTER COLUMN previous_seq SET NOT NULL",
		"ALTER TABLE b24_sources DROP CONSTRAINT b24_sources_pkey CASCADE",
		"ALTER TABLE b24_outbox DROP CONSTRAINT b24_outbox_pkey",
		dropDialogKey,
		dropDialogKey + "; ALTER TABLE b24_dialogs ADD UNIQUE (source, id) DEFERRABLE",
		dropDialogKey + "; CREATE UNIQUE INDEX replacement ON b24_dialogs(source, id) WHERE due IS NULL",
		dropDialogKey + "; CREATE UNIQUE INDEX replacement ON b24_dialogs(source, id, due)",
		dropDialogKey + "; CREATE UNIQUE INDEX replacement ON b24_dialogs(source, due) INCLUDE (id)",
		"DROP INDEX b24_pending",
		"ALTER TABLE b24_outbox ALTER COLUMN seq DROP DEFAULT",
		"ALTER TABLE b24_outbox ALTER COLUMN seq SET DEFAULT 1",
		"ALTER SEQUENCE b24_outbox_seq_seq OWNED BY NONE",
		"ALTER SEQUENCE b24_outbox_seq_seq CACHE 4",
		"ALTER SEQUENCE b24_outbox_seq_seq CYCLE",
		"ALTER SEQUENCE b24_outbox_seq_seq INCREMENT BY 2",
		"SELECT setval('b24_outbox_seq_seq', 9223372036854775807, true)",
		"ALTER TABLE b24_outbox ALTER COLUMN status SET DEFAULT 'sent'",
		"CREATE SEQUENCE other_seq; ALTER TABLE b24_outbox ALTER COLUMN seq SET DEFAULT nextval('other_seq')",
		"ALTER TABLE b24_outbox ALTER COLUMN status DROP DEFAULT",
		"ALTER TABLE b24_outbox ALTER COLUMN due DROP DEFAULT",
		"ALTER TABLE b24_outbox ALTER COLUMN attempts DROP DEFAULT",
		"ALTER TABLE b24_outbox ALTER COLUMN created_at DROP DEFAULT",
		"ALTER TABLE b24_sources ALTER COLUMN next_offset DROP DEFAULT",
		"ALTER TABLE b24_outbox DROP COLUMN template_id",
		"ALTER TABLE b24_outbox DROP COLUMN turn_no",
		"ALTER TABLE b24_sources DROP COLUMN next_offset",
		"ALTER TABLE b24_dialogs DROP COLUMN state CASCADE",
	} {
		t.Run(change, func(t *testing.T) {
			db := testPool(t)
			installV010(t, db)
			if _, err := db.Exec(t.Context(), change); err != nil {
				t.Fatal(err)
			}
			requireRejectedBaseline(t, db)
		})
	}
}

func TestEquivalentDialogKey(t *testing.T) {
	db := testPool(t)
	installV010(t, db)
	ctx := t.Context()
	if _, err := db.Exec(ctx, `
		ALTER TABLE b24_dialogs DROP CONSTRAINT b24_dialogs_pkey CASCADE;
		CREATE UNIQUE INDEX replacement ON b24_dialogs(id, source) INCLUDE (due);
		ALTER TABLE b24_outbox ADD FOREIGN KEY (source, dialog) REFERENCES b24_dialogs(source, id)`); err != nil {
		t.Fatal(err)
	}
	if err := Run(ctx, db, "up"); err != nil {
		t.Fatal(err)
	}
}

func TestBaselineSearchPath(t *testing.T) {
	ctx := t.Context()
	db := testPool(t)
	installV010(t, db)
	if _, err := db.Exec(ctx, `
		INSERT INTO b24_sources(source,next_offset) VALUES ('bot',41);
		INSERT INTO b24_dialogs(source,id,state) VALUES ('bot','chat','{}');
		INSERT INTO b24_outbox(source,dialog,generation,kind,body,reply_id,command_id)
		VALUES ('bot','chat',0,'answer','pending',1,0)`); err != nil {
		t.Fatal(err)
	}
	empty := testPool(t)
	// First omit the populated schema entirely, then put it after an empty one.
	requireRejectedBaseline(t, empty)
	cfg := empty.Config()
	cfg.ConnConfig.RuntimeParams["search_path"] += "," + db.Config().ConnConfig.RuntimeParams["search_path"]
	mixed, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer mixed.Close()
	requireRejectedBaseline(t, mixed)
	var preserved bool
	err = mixed.QueryRow(ctx, `SELECT EXISTS (
		SELECT 1 FROM b24_sources JOIN b24_outbox USING (source)
		WHERE source='bot' AND next_offset=41 AND body='pending' AND status='queued'
	)`).Scan(&preserved)
	if err != nil || !preserved {
		t.Fatalf("legacy cursor or pending delivery hidden: %v", err)
	}
	for _, name := range []string{"b24_sources", "b24_dialogs", "b24_outbox"} {
		var shadowed bool
		if err := empty.QueryRow(ctx, "SELECT to_regclass($1) IS NOT NULL", name).Scan(&shadowed); err != nil || shadowed {
			t.Fatalf("shadow table %s created=%t, err=%v", name, shadowed, err)
		}
	}
	if err := Run(ctx, db, "up"); err != nil {
		t.Fatalf("retry with corrected search path: %v", err)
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

func TestRestoredDeliverySequence(t *testing.T) {
	db := testPool(t)
	installV010(t, db)
	ctx := t.Context()
	if _, err := db.Exec(ctx, `
		INSERT INTO b24_sources(source) VALUES ('bot');
		INSERT INTO b24_dialogs(source,id,state) VALUES ('bot','chat','{}');
		INSERT INTO b24_outbox(seq,source,dialog,generation,kind,body,reply_id,command_id)
		VALUES (41,'bot','chat',0,'answer','restored',1,0)`); err != nil {
		t.Fatal(err)
	}
	requireRejectedBaseline(t, db)
	var last int64
	var called bool
	err := db.QueryRow(ctx, "SELECT last_value, is_called FROM b24_outbox_seq_seq").Scan(&last, &called)
	if err != nil || last != 1 || called {
		t.Fatalf("sequence changed: last=%d called=%t err=%v", last, called, err)
	}
	// The same last_value refers to different next IDs before and after a call.
	if _, err := db.Exec(ctx, "SELECT setval('b24_outbox_seq_seq', 41, false)"); err != nil {
		t.Fatal(err)
	}
	requireRejectedBaseline(t, db)
	if _, err := db.Exec(ctx, "SELECT setval('b24_outbox_seq_seq', 41, true)"); err != nil {
		t.Fatal(err)
	}
	if err := Run(ctx, db, "up"); err != nil {
		t.Fatal(err)
	}
	var next int64
	err = db.QueryRow(ctx, `INSERT INTO b24_outbox(source,dialog,generation,kind,body,reply_id,command_id)
		VALUES ('bot','chat',0,'answer','new',2,0) RETURNING seq`).Scan(&next)
	if err != nil || next != 42 {
		t.Fatalf("next delivery ID=%d, err=%v", next, err)
	}
}
