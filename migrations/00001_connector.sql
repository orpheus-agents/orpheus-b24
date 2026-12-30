-- +goose Up
-- v0.1.0 already has all six indexes. Even CREATE INDEX IF NOT EXISTS
-- would block writers before PostgreSQL checks the index name.
-- +goose StatementBegin
DO $$
DECLARE
    delivery_sequence regclass;
    highest_id bigint;
    next_id numeric;
BEGIN
    -- A dedicated database is fresh only if no schema has connector tables.
    IF NOT EXISTS (
        SELECT FROM pg_class
        WHERE relname IN ('b24_sources', 'b24_dialogs', 'b24_outbox')
          AND relkind IN ('r', 'p') AND relpersistence <> 't'
    ) THEN
        RETURN;
    END IF;

    -- Unqualified CREATE TABLE targets current_schema(), but a runtime
    -- query can resolve a table later on search_path. Require both to agree.
    IF EXISTS (
        SELECT FROM (VALUES
            ('b24_sources', ARRAY['source']),
            ('b24_dialogs', ARRAY['source', 'id']),
            ('b24_outbox', ARRAY['seq'])
        ) AS required(tbl, key_cols)
        WHERE NOT EXISTS (
            SELECT FROM pg_class t JOIN pg_namespace n ON n.oid = t.relnamespace
            WHERE t.oid = to_regclass(required.tbl) AND t.relkind = 'r'
              AND n.nspname = current_schema()
              -- Match the full unique key in either order. INCLUDE columns
              -- do not enforce uniqueness and cannot replace a key column.
              AND EXISTS (
                  SELECT FROM pg_index i
                  WHERE i.indrelid = t.oid AND i.indisunique AND i.indisvalid AND i.indimmediate
                    AND i.indpred IS NULL AND i.indnkeyatts = cardinality(required.key_cols)
                    AND required.key_cols <@ ARRAY(
                        SELECT a.attname::text
                        FROM unnest(i.indkey) WITH ORDINALITY AS k(num, pos)
                        JOIN pg_attribute a ON a.attrelid = t.oid AND a.attnum = k.num
                        WHERE k.pos <= i.indnkeyatts AND a.attnotnull AND NOT a.attisdropped
                    )
              )
        )
    ) OR EXISTS (
        -- Untargeted ON CONFLICT checks every unique and exclusion constraint.
        SELECT FROM pg_constraint
        WHERE conrelid IN (to_regclass('b24_sources'), to_regclass('b24_dialogs'))
          AND contype IN ('p', 'u', 'x') AND condeferrable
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

    delivery_sequence := pg_get_serial_sequence('b24_outbox', 'seq')::regclass;

    -- Match runtime types and nullability. Check defaults for columns
    -- omitted by EnsureSource and EnqueuePart, including the owned sequence.
    IF EXISTS (
        SELECT FROM (VALUES
            ('b24_sources', 'source',       'text',        true,  NULL),
            ('b24_sources', 'next_offset',  'bigint',      true,  '0'),
            ('b24_sources', 'last_poll',    'timestamptz', false, NULL),
            ('b24_dialogs', 'source',       'text',        true,  NULL),
            ('b24_dialogs', 'id',           'text',        true,  NULL),
            ('b24_dialogs', 'state',        'jsonb',       true,  NULL),
            ('b24_dialogs', 'due',          'timestamptz', false, NULL),
            ('b24_outbox',  'seq',          'bigint',      true,  format('nextval(%L::regclass)',
                delivery_sequence::text)),
            ('b24_outbox',  'source',       'text',        true,  NULL),
            ('b24_outbox',  'dialog',       'text',        true,  NULL),
            ('b24_outbox',  'generation',   'bigint',      true,  NULL),
            ('b24_outbox',  'kind',         'text',        true,  NULL),
            ('b24_outbox',  'body',         'text',        true,  NULL),
            ('b24_outbox',  'reply_id',     'bigint',      true,  NULL),
            ('b24_outbox',  'command_id',   'bigint',      true,  NULL),
            ('b24_outbox',  'requester',    'bigint',      true,  NULL),
            ('b24_outbox',  'previous_seq', 'bigint',      false, NULL),
            ('b24_outbox',  'status',       'text',        true,  '''queued''::text'),
            ('b24_outbox',  'attempts',     'integer',     true,  '0'),
            ('b24_outbox',  'due',          'timestamptz', true,  'now()'),
            ('b24_outbox',  'published_id', 'bigint',      false, NULL),
            ('b24_outbox',  'created_at',   'timestamptz', true,  'now()'),
            ('b24_outbox',  'turn_no',      'bigint',      true,  NULL),
            ('b24_outbox',  'template_id',  'uuid',        false, NULL)
        ) AS required(tbl, col, typ, nonnull, expected)
        WHERE NOT EXISTS (
            SELECT FROM pg_attribute a
            LEFT JOIN pg_attrdef d ON d.adrelid = a.attrelid AND d.adnum = a.attnum
            WHERE a.attrelid = to_regclass(required.tbl) AND a.attname = required.col
              AND NOT a.attisdropped AND a.atttypid = required.typ::regtype
              AND a.atttypmod = -1 AND a.attnotnull = required.nonnull
              AND (required.expected IS NULL OR pg_get_expr(d.adbin, d.adrelid) = required.expected)
        )
    ) THEN
        RAISE EXCEPTION 'incomplete v0.1.0 connector schema' USING ERRCODE = 'B2401';
    END IF;

    -- Read committed IDs first. Concurrent inserts can only move the
    -- ascending, uncached sequence forward. Never consume a delivery ID.
    SELECT max(seq) INTO highest_id FROM b24_outbox;
    EXECUTE format('SELECT last_value::numeric + is_called::int FROM %s', delivery_sequence)
        INTO next_id;
    IF next_id <= highest_id OR NOT EXISTS (
        SELECT FROM pg_sequence
        WHERE seqrelid = delivery_sequence AND seqincrement = 1 AND seqcache = 1
          AND NOT seqcycle AND next_id <= seqmax
    ) THEN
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
