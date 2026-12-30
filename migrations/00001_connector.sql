-- +goose Up
-- Adopt the existing v0.1.0 tables and indexes on the first upgrade.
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
CREATE INDEX IF NOT EXISTS b24_due ON b24_dialogs(source,due) WHERE due IS NOT NULL;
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
CREATE INDEX IF NOT EXISTS b24_pending ON b24_outbox(source,seq) WHERE status IN ('queued','sending');
CREATE INDEX IF NOT EXISTS b24_replies ON b24_outbox(source,dialog,generation,published_id) WHERE published_id IS NOT NULL;

CREATE INDEX IF NOT EXISTS b24_active ON b24_dialogs(source) WHERE state ? 'Run';

CREATE INDEX IF NOT EXISTS b24_outbox_age ON b24_outbox(source,created_at)
    WHERE status IN ('sent','discarded');
CREATE INDEX IF NOT EXISTS b24_outbox_dependency ON b24_outbox(previous_seq)
    WHERE status IN ('queued','sending');

-- +goose Down
DROP TABLE b24_outbox;
DROP TABLE b24_dialogs;
DROP TABLE b24_sources;
