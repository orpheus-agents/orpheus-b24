-- +goose Up
-- An interrupted attempt has no rejection receipt. Existing attempts
-- without recorded outcomes must also keep their original delivery ID.
ALTER TABLE b24_outbox ADD COLUMN rejected_attempts integer NOT NULL DEFAULT 0;

-- +goose Down
ALTER TABLE b24_outbox DROP COLUMN rejected_attempts;
