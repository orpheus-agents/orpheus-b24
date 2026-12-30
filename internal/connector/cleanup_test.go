package connector

import (
	"testing"

	"github.com/orpheus-agents/orpheus-b24/internal/bitrix24"
)

func TestCleanupKeepsPendingAndReplyTargets(t *testing.T) {
	ctx := t.Context()
	c, _ := fixture(t, nil)
	must(t, c.ingest(ctx, 0, bitrix24.Page{NextOffset: 2, Events: []bitrix24.Event{event(1, 1, "first")}}))
	_, err := c.DB.Exec(ctx, `INSERT INTO b24_outbox(source,dialog,generation,kind,body,reply_id,command_id,status,published_id,created_at)
  SELECT $1,$2,g,'answer','text',0,0,s,mid,now()-age FROM (VALUES
  (0,'sent',101,interval '45 days'),(0,'sent',102,interval '50 days'),
  (0,'sending',NULL,interval '45 days'),(0,'queued',NULL,interval '45 days'),
  (0,'failed',NULL,interval '45 days'),(0,'unknown',NULL,interval '45 days'),
  (0,'discarded',NULL,interval '45 days'),(0,'sent',103,interval '2 days')) AS x(g,s,mid,age)`, c.source, first)
	must(t, err)
	_, err = c.DB.Exec(ctx, "UPDATE b24_outbox SET mention_user_id=1, mention_name='Tester' WHERE published_id=101")
	must(t, err)
	_, err = c.DB.Exec(ctx, "UPDATE b24_outbox SET previous_seq=(SELECT seq FROM b24_outbox WHERE published_id=102) WHERE status='queued'")
	must(t, err)
	c.RetentionDays = 0
	must(t, c.prune(ctx))
	var n int
	must(t, c.DB.QueryRow(ctx, "SELECT count(*) FROM b24_outbox WHERE body<>''").Scan(&n))
	if n != 8 {
		t.Fatal("cleanup not disabled", n)
	}
	c.RetentionDays = 30
	for range 2 {
		must(t, c.prune(ctx))
	}
	must(t, c.DB.QueryRow(ctx, "SELECT count(*) FROM b24_outbox WHERE body='text'").Scan(&n))
	if n != 6 {
		t.Fatal("lost a protected record", n)
	}
	must(t, c.DB.QueryRow(ctx, "SELECT count(*) FROM b24_outbox WHERE published_id=101 AND mention_user_id IS NULL AND mention_name IS NULL").Scan(&n))
	if n != 1 {
		t.Fatal("retained expired mention")
	}
	must(t, c.update(ctx, first, func(x *change) error {
		ok, err := x.sentMessage(101)
		if !ok {
			t.Error("reply target missing")
		}
		x.s.Generation++
		return err
	}))
	must(t, c.prune(ctx))
	must(t, c.DB.QueryRow(ctx, "SELECT count(*) FROM b24_outbox WHERE published_id=101 OR status='discarded'").Scan(&n))
	if n != 0 {
		t.Fatal("expired rows retained", n)
	}
}
