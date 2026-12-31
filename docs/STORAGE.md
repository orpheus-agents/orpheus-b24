# Diagnostics and recovery

```sh
docker compose logs --tail=80 connector
docker compose exec b24-db psql -U bitrix24 -d bitrix24 -c "SELECT seq,kind,status,attempts,created_at FROM b24_outbox WHERE status IN ('failed','unknown') ORDER BY seq DESC LIMIT 20"
```

| Symptom | What to check |
|---|---|
| Startup fails | Check migrations, bot ownership and duplicate instances. The PostgreSQL lock applies only to one database. |
| No events | Check `orpheus_b24_last_poll_timestamp_seconds` on `/metrics` and [polling recovery](#polling-recovery). |
| Missing reply | Check [delivery recovery](#delivery-recovery) and the outbox status before resending. |
| Missing file | Check the [download manifest](WORKFLOWS.md#incoming-files). |

Compose maps host `127.0.0.1:8083` to container `:8080`. The standalone `LISTEN_ADDR` defaults to `127.0.0.1:8080`. Keep `/healthz`, `/readyz` and `/metrics` private.

## Database migrations

Use a dedicated PostgreSQL database. Compose runs `migrate up` before the
connector starts. Goose serializes migrations with a PostgreSQL session lock
and records each applied version in `goose_db_version`.

The initial migration creates an empty schema. For unversioned v0.1.0
installations, run the v0.2.0 migration first. Existing versioned databases
skip the initial migration. From v0.2.0, `migrate up` adds the agent
message ID and final answer order (migration 2), then the mention target's
ID and name (migration 3). Migrations 4 and 5 build partial indexes
concurrently to count occupied workflow slots and find progress messages
by agent message ID. Migration 6 indexes the final delivery order per bot
and per dialog. Migration 7 adds a count of explicit rejections. Existing
attempts without a recorded outcome keep their delivery ID.

**Running `migrate down` rolls back one version. Reverting the first
migration drops all three connector tables and their data.**

## Polling recovery

`Event.get` starts with 100 events and a 20-second deadline per request.
The connector halves the limit down to one event on any of these failures.

- A response exceeds 16 MiB.
- The client times out waiting for headers or reading an HTTP 200 or 503 body.
- The portal returns HTTP 503 with [`BITRIX_REST_V3_EXCEPTION_LIMITER_QUERYTIMELIMITEXCEPTION`](https://apidocs.bitrix24.com/settings/performance/limits.html).
- Saving a page of two or more events exceeds the database deadline.

Look for `retrying smaller event page` in the logs. The reason and new limit
identify the retry. It keeps the same offset and honors `Retry-After`.
Other errors do not shrink the page. If a single event still fails, the
poll loop backs off and starts a new fetch at the last committed offset.

The connector allows 5 seconds to read the offset and 30 seconds to save
the whole page, including waits for a database connection or lock.
These limits exclude the Bitrix24 request. After a write timeout, the next
poll reads from the last committed offset with half as many events.
While events are waiting, each full page saved in under 15 seconds doubles
the limit up to 100. Once the backlog clears, the limit resets to 100.

PostgreSQL commits the events and `nextOffset` together. The next poll
acknowledges them. Even an empty successful poll updates the timestamp.
If it stops advancing, check the logs. After a restart, check
`b24_sources.last_poll` for the previous success. Bitrix24 [expires events
after 24 hours](https://apidocs.bitrix24.com/api-reference/chat-bots/chat-bots-v2/imbot.v2/events/event-get.html),
so a longer outage can leave gaps even after polling resumes.

## Delivery recovery

| Bitrix24 method | Duplicate protection | After a crash or lost receipt |
|---|---|---|
| `Chat.Message.send` (including group commands) | The outbox stores one UUIDv4 per part. Bitrix24 returns the original message ID for the same `fields.templateId`. | Retry with the same UUID after checking the chat generation and access. |
| `Command.answer` (private commands) | No documented duplicate protection. | Mark the outcome `unknown`. Check the chat before repeating the command. |

Each part has at most three attempts, including retries after rate limits.
On HTTP 503, a valid `Retry-After` delays the next attempt. The queue keeps
the delivery ID and retry time across restarts. Without a receipt, the last
attempt stays `unknown`. Private command answers cannot safely retry a 503
unless the portal explicitly rejected the request due to a rate limit.
An interrupted send without a stored UUID or with no attempts left stays
`unknown`. Check the chat before resending. A failed or unconfirmed part
blocks the rest of that answer, even across a previously published comment.

For a personal mention, the sender checks membership and the exact saved
name before reserving a send slot. A reset during lookup discards the answer. Waiting
for the portal rate limit does not count as a send attempt.

A slow database write retries the receipt without sending the message again.
Each retry checks whether the comment has since become a final answer.
When a progress update becomes a final answer with identical ID and text,
the connector reuses confirmed deliveries and keeps the delivery ID,
attempts and retry time for pending or uncertain sends.

A rejection settles only that attempt. If an earlier attempt may have
reached Bitrix24, retries keep the same `templateId` across restarts and
promotion. After three attempts without confirmation the outcome stays
`unknown`. A final answer gets a fresh ID only if Bitrix24 explicitly
rejected every attempt to send the comment.

History and retries follow the final answer order. The connector leaves
published comments in place and never posts them twice, even on cancellation.
When a partial answer reuses a comment, the connector sends the timeout
or token-limit notice separately.
A failed run still delivers the available answer.
A separate notice explains known errors in the configured language
and includes the error code when valid. Internal error details stay out of
the chat and the notice stays out of history.

## Sessions and cancellation

After a disconnect, the connector checks the run over REST. A finished run exposes only the last answer part. The connector resumes the stream from its saved cursor to recover earlier parts and receipts. If the stream is still down, it reads the session event log over REST. PostgreSQL commits the final cursor, receipts and outgoing answer together. After a rollback, the connector reads from the last committed cursor.

If the session becomes inaccessible, the connector sends any result confirmed during `/stop` together with saved answer parts. Without a confirmed result, it warns the chat. The next request starts a fresh session with [recent history](WORKFLOWS.md#sessions-and-history).

If a requester or a contributor to the submitted context loses access before
Orpheus confirms a run, the connector looks up the run and requests cancellation
if it is active. Discussion and files trimmed from the request do not trigger
cancellation. If any requester still has access, the chat receives one warning
without the original content.
Check the result in Orpheus before trying again.

If a workflow changes while a clarification is in flight, the connector
checks delivery for senders who still have access, even after HTTP 202.
If only access changes, the remaining authors keep their part of the batch.
Earlier discussion from permitted participants stays with the next request.
The connector can transfer it only after a confirmed rejection because
the run ended before delivery. A revision change rules out transfer.
Once the old run ends,
it looks up any missing receipt using the original idempotency key and the
standard 30-second client timeout. After a temporary failure, retries start
after 2 seconds and the delay doubles up to 64 seconds.
Only the lookup repeats. The connector never retries the original POST.
Queued requests wait across restarts. After a successful lookup or permanent
refusal, the replacement session includes only confirmed deliveries.

- Restored requests and delivered clarifications keep the quoted text, original message ID and author ID. Quotes count toward the history limit. `/new` clears them with the rest of the conversation.
- The connector combines answer messages in order. An update to the same message replaces that part. The final message appears only once.
- Delivery receipts and usage can follow the completion event. After a disconnect, the connector reconnects once, then checks the event log. If both fail, it sends the completed answer and checks history for missing receipts. It accounts for late usage when the session resumes.
- Under the same workflow revision, if Orpheus confirms a run finished before receiving a clarification, the connector queues it once, ahead of later requests. A cancelled or failed run never triggers this transfer.
- If the session disappears during a clarification, the connector keeps the original request and idempotency key until Orpheus confirms or rejects it.
- If a run finishes before `/stop` takes effect, the connector reads the remaining events and sends the assembled answer once. `/new` drops queued replies in that chat, including `/id` requests made before access was granted. Bitrix24 may still deliver a message already submitted.
- `/stop` preserves confirmed clarifications. Each history lookup after a stop has a 2-second timeout. If history is unavailable, the connector retries once while idle. It never resubmits withdrawn input.
- A rejected cancellation triggers a warning. Check the original task in Orpheus before repeating it.
- If the run ID is unknown, the connector checks twice. Verify the outcome in Orpheus before repeating work with side effects.

Group replies can fall back to unquoted text only when Bitrix24 explicitly
rejects a missing reply target. A delayed delivery keeps its original place
in the conversation. A fresh session waits for pending answer receipts.
Progress updates and retries expire on `/stop`, when the run finishes or when commentary is disabled.

## Retention

Protect the database and backups. They contain private messages. `B24_RETENTION_DAYS` defaults to 30. Set it to 0 to disable cleanup.

Cleanup runs at startup and hourly. It keeps records needed by pending parts
and progress receipts for unfinished runs. Other expired sent and discarded
records are removed. Current reply IDs survive without text or mention targets.
Unresolved deliveries, chat history and Orpheus records remain.
