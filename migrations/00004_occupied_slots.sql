-- +goose NO TRANSACTION

-- +goose Up
-- An interrupted concurrent build can leave an invalid index behind.
DROP INDEX CONCURRENTLY IF EXISTS b24_occupied_slots;
CREATE INDEX CONCURRENTLY b24_occupied_slots
    ON b24_dialogs (source, (state->>'Workflow'))
    WHERE state ? 'Run' OR state->>'Pending' IS NOT NULL OR state->>'Cancel' IS NOT NULL;

-- +goose Down
DROP INDEX CONCURRENTLY IF EXISTS b24_occupied_slots;
