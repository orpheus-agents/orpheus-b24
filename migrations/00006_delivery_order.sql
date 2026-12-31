-- +goose NO TRANSACTION

-- +goose Up
-- Scan in final answer order and check earlier parts in one dialog.
DROP INDEX CONCURRENTLY IF EXISTS b24_delivery_order;
CREATE INDEX CONCURRENTLY b24_delivery_order
    ON b24_outbox (source, COALESCE(answer_order, seq))
    WHERE status = 'queued';

DROP INDEX CONCURRENTLY IF EXISTS b24_dialog_order;
CREATE INDEX CONCURRENTLY b24_dialog_order
    ON b24_outbox (source, dialog, COALESCE(answer_order, seq))
    WHERE status IN ('queued', 'sending');

-- +goose Down
DROP INDEX CONCURRENTLY IF EXISTS b24_dialog_order;
DROP INDEX CONCURRENTLY IF EXISTS b24_delivery_order;
