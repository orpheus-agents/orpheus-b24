-- +goose Up
-- v0.1.0 already has all six indexes. Even CREATE INDEX IF NOT EXISTS
-- would block writers before PostgreSQL checks the index name.
-- +goose StatementBegin
DO $$
BEGIN
    IF to_regclass('b24_sources') IS NULL AND to_regclass('b24_dialogs') IS NULL
       AND to_regclass('b24_outbox') IS NULL THEN
        RETURN;
    END IF;

    -- Unqualified CREATE TABLE targets current_schema(), but a runtime
    -- query can resolve a table later on search_path. Require both to agree.
    IF EXISTS (
        SELECT FROM (VALUES
            ('b24_sources', ARRAY['source', 'next_offset', 'last_poll']),
            ('b24_dialogs', ARRAY['source', 'id', 'state', 'due']),
            ('b24_outbox', ARRAY['seq', 'source', 'dialog', 'generation', 'kind', 'body',
                'reply_id', 'command_id', 'requester', 'previous_seq', 'status', 'attempts',
                'due', 'published_id', 'created_at', 'turn_no', 'template_id'])
        ) AS required(tbl, cols)
        WHERE NOT EXISTS (
            SELECT FROM pg_class t JOIN pg_namespace n ON n.oid = t.relnamespace
            WHERE t.oid = to_regclass(required.tbl) AND t.relkind = 'r'
              AND n.nspname = current_schema()
              AND required.cols <@ ARRAY(
                  SELECT attname::text FROM pg_attribute
                  WHERE attrelid = t.oid AND attnum > 0 AND NOT attisdropped
              )
        )
    ) OR (
        SELECT count(*) FROM pg_index i
        JOIN pg_class idx ON idx.oid = i.indexrelid
        WHERE i.indisvalid AND (
            (i.indrelid = to_regclass('b24_dialogs') AND idx.relname IN ('b24_due', 'b24_active'))
            OR (i.indrelid = to_regclass('b24_outbox') AND idx.relname IN (
                'b24_pending', 'b24_replies', 'b24_outbox_age', 'b24_outbox_dependency'))
        )
    ) <> 6 THEN
        RAISE EXCEPTION 'incomplete v0.1.0 connector schema' USING ERRCODE = 'B2401';
    END IF;
END $$;
-- +goose StatementEnd

CREATE TABLE IF NOT EXISTS b24_sources (
    source text PRIMARY KEY,
    next_offset bigint NOT NULL DEFAULT 0,
    last_poll timestamptz
);
CREATE TABLE IF NOT EXISTS b24_dialogs (
    source text NOT NULL REFERENCES b24_sources,
    id text NOT NULL,
    state jsonb NOT NULL,
    due timestamptz,
    PRIMARY KEY (source,id)
);
CREATE TABLE IF NOT EXISTS b24_outbox (
    seq bigserial PRIMARY KEY,
    source text NOT NULL,
    dialog text NOT NULL,
    generation bigint NOT NULL,
    kind text NOT NULL,
    body text NOT NULL,
    reply_id bigint NOT NULL,
    command_id bigint NOT NULL,
    requester bigint NOT NULL DEFAULT 0,
    previous_seq bigint,
    status text NOT NULL DEFAULT 'queued',
    attempts integer NOT NULL DEFAULT 0,
    due timestamptz NOT NULL DEFAULT now(),
    published_id bigint,
    created_at timestamptz NOT NULL DEFAULT now(),
    turn_no bigint NOT NULL DEFAULT 0,
    template_id uuid,
    FOREIGN KEY(source,dialog) REFERENCES b24_dialogs
);

-- Only newly created tables need indexes.
-- +goose StatementBegin
DO $$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_index WHERE indrelid = 'b24_dialogs'::regclass AND NOT indisprimary) THEN
        CREATE INDEX b24_due ON b24_dialogs(source,due) WHERE due IS NOT NULL;
        CREATE INDEX b24_pending ON b24_outbox(source,seq) WHERE status IN ('queued','sending');
        CREATE INDEX b24_replies ON b24_outbox(source,dialog,generation,published_id) WHERE published_id IS NOT NULL;
        CREATE INDEX b24_active ON b24_dialogs(source) WHERE state ? 'Run';
        CREATE INDEX b24_outbox_age ON b24_outbox(source,created_at)
            WHERE status IN ('sent','discarded');
        CREATE INDEX b24_outbox_dependency ON b24_outbox(previous_seq)
            WHERE status IN ('queued','sending');
    END IF;
END $$;
-- +goose StatementEnd

-- +goose Down
DROP TABLE b24_outbox;
DROP TABLE b24_dialogs;
DROP TABLE b24_sources;
