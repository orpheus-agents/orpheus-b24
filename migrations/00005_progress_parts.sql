-- +goose NO TRANSACTION

-- +goose Up
DROP INDEX CONCURRENTLY IF EXISTS b24_progress_parts;
CREATE INDEX CONCURRENTLY b24_progress_parts
    ON b24_outbox (agent_message_id) WHERE kind = 'progress';

-- +goose Down
DROP INDEX CONCURRENTLY IF EXISTS b24_progress_parts;
