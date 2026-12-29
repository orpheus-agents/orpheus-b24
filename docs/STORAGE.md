# Diagnostics and recovery

```sh
docker compose logs --tail=80 connector
docker compose exec b24-db psql -U bitrix24 -d bitrix24 -c "SELECT seq,kind,status,attempts,created_at FROM b24_outbox WHERE status IN ('failed','unknown') ORDER BY seq DESC LIMIT 20"
```

| Symptom | What to check |
|---|---|
| Startup fails | Check migrations, bot ownership and duplicate instances. The PostgreSQL lock applies only to one database. |
| No events | Check `b24_last_successful_poll_seconds` on `/metrics`. Events may expire after 24 hours. |
| Missing reply | Check the chat before resending. Lost receipts and interrupted sends become `unknown`. Unconfirmed parts block the rest of that reply. |
| Missing file | Check the download manifest. |

Compose maps host `127.0.0.1:8083` to container `:8080`. The standalone `LISTEN_ADDR` defaults to `127.0.0.1:8080`. Keep `/healthz`, `/readyz` and `/metrics` private.

## Sessions and cancellation

After a disconnect, the connector checks the run over REST and resumes active SSE streams. When replacing a session it can restore up to 64 history entries or 128 KiB, whichever limit comes first.

- A completed answer may arrive after `/stop`. After `/new`, pending replies are dropped. Bitrix24 may still deliver a message already submitted.
- If the run ID is unknown, the connector checks twice. Verify the outcome in Orpheus before repeating work with side effects.

## Retention

Protect the database and backups. They contain private messages. `B24_RETENTION_DAYS` defaults to 30. Set it to 0 to disable cleanup.

Cleanup runs at startup and hourly. It removes expired sent and discarded records unless pending parts depend on them. Current reply IDs survive without text. Unresolved deliveries, chat history and Orpheus records remain.
