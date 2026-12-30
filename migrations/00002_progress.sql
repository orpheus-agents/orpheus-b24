-- +goose Up
ALTER TABLE b24_outbox ADD COLUMN agent_message_id uuid, ADD COLUMN answer_order bigint;

-- +goose Down
ALTER TABLE b24_outbox DROP COLUMN agent_message_id, DROP COLUMN answer_order;
