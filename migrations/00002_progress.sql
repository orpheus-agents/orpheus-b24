-- +goose Up
ALTER TABLE b24_outbox ADD COLUMN agent_message_id uuid;

-- +goose Down
ALTER TABLE b24_outbox DROP COLUMN agent_message_id;
