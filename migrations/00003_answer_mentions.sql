-- +goose Up
ALTER TABLE b24_outbox ADD COLUMN mention_user_id bigint, ADD COLUMN mention_name text;

-- +goose Down
ALTER TABLE b24_outbox DROP COLUMN mention_user_id, DROP COLUMN mention_name;
