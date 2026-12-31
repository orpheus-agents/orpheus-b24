-- +goose Up
CREATE TABLE b24_sources (
    source text PRIMARY KEY,
    next_offset bigint NOT NULL DEFAULT 0,
    last_poll timestamptz
);
CREATE TABLE b24_dialogs (
    source text NOT NULL REFERENCES b24_sources,
    id text NOT NULL,
    state jsonb NOT NULL,
    due timestamptz,
    PRIMARY KEY (source,id)
);
CREATE TABLE b24_outbox (
    seq bigserial PRIMARY KEY,
    source text NOT NULL,
    dialog text NOT NULL,
    generation bigint NOT NULL,
    kind text NOT NULL,
    body text NOT NULL,
    reply_id bigint NOT NULL,
    command_id bigint NOT NULL,
    requester bigint NOT NULL DEFAULT 0,
    delivery_id uuid NOT NULL,
    status text NOT NULL DEFAULT 'queued',
    attempts integer NOT NULL DEFAULT 0,
    rejected_attempts integer NOT NULL DEFAULT 0,
    due timestamptz NOT NULL DEFAULT now(),
    published_id bigint,
    created_at timestamptz NOT NULL DEFAULT now(),
    turn_no bigint NOT NULL DEFAULT 0,
    template_id uuid,
    agent_message_id uuid,
    answer_order bigint,
    FOREIGN KEY(source,dialog) REFERENCES b24_dialogs
);

CREATE INDEX b24_due ON b24_dialogs(source,due) WHERE due IS NOT NULL;
CREATE INDEX b24_active ON b24_dialogs(source) WHERE state ? 'Run';
CREATE INDEX b24_occupied_slots ON b24_dialogs (source, (state->>'Workflow'))
    WHERE state ? 'Run' OR state->>'Pending' IS NOT NULL OR state->>'Cancel' IS NOT NULL;

CREATE INDEX b24_delivery_order ON b24_outbox (source, COALESCE(answer_order, seq))
    WHERE status = 'queued';
CREATE INDEX b24_dialog_order ON b24_outbox (source, dialog, COALESCE(answer_order, seq))
    WHERE status IN ('queued', 'sending');
CREATE INDEX b24_progress_parts ON b24_outbox (agent_message_id) WHERE kind = 'progress';
CREATE INDEX b24_replies ON b24_outbox(source,dialog,generation,published_id) WHERE published_id IS NOT NULL;
CREATE INDEX b24_outbox_age ON b24_outbox(source,created_at)
    WHERE status IN ('sent','discarded');
CREATE INDEX b24_delivery_parts ON b24_outbox(delivery_id, COALESCE(answer_order, seq))
    WHERE status <> 'sent';

-- +goose Down
DROP TABLE b24_outbox;
DROP TABLE b24_dialogs;
DROP TABLE b24_sources;
