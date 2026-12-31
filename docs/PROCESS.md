# Process settings

Set `B24_LANGUAGE` to `en` (default) or `ru`. The process reads it once
at startup and rejects empty or unsupported values. This controls the
connector's replies, including help, status, errors and public ID requests.
The connector preserves the language of user input and agent output.

## Orpheus

Set `ORPHEUS_BASE_URL` to the server origin without `/api/v1`. Use HTTPS
outside a trusted private network. Set `ORPHEUS_API_KEY` to the project key.
Blank keys and ASCII control characters, including line breaks, are invalid.
Use Orpheus 0.28.0 or later. Each workflow needs an active profile, an active
account and a sandbox template that supports the profile's harness.

For each bot, the public Go client checks each distinct profile and template pair once per pass, up to four pairs at a time. Each pass has a 30-second deadline. Each catalog response is limited to 1 MiB.

## Startup

`check` validates workflow files, language, retention and the format of
`ORPHEUS_API_KEY` if supplied. It needs no credentials or network access.
`validate` checks the Orpheus catalog once and verifies the bot and its polling
mode. `serve` retries temporary catalog and bot failures every five seconds,
respecting longer portal cooldowns. Invalid settings stop startup.

Use a direct PostgreSQL connection or session pooling. Allow one connection
per bot plus at least one for normal work. During reload, count both current
and newly added bots. The process reserves new locks before stopping any
poller. If a lock is taken or the pool is too small, the old bots keep running.

[Bitrix24 Cloud](https://apidocs.bitrix24.com/settings/performance/limits.html)
counts requests by portal and source IP. In one process, bots on the same
portal share a 500 ms gap and pause together after a rate limit, including
during reload. A method resource limit pauses only that method on the
affected webhook. Other portals keep their own quota.

## Health and metrics

Keep the system listener private. `LISTEN_ADDR` defaults to `127.0.0.1:8080`.
`GET /healthz` checks the HTTP process. `GET /readyz` returns 503 during
startup and shutdown and 200 after recovery. A process may be ready even
if the latest poll failed.

Readiness requires every configured bot. On SIGHUP the connector checks
the catalog and bots once, while the old pollers are still running.
After a successful check and lock reservation, the new pollers resume
from PostgreSQL without repeating the API checks.
Wait for delivery and cancellation before removing a bot. A removed bot's
records stay in the database. A fatal bot error stops the shared process.

`GET /metrics` exports the following Prometheus series with prefix `orpheus_b24_`.
Timestamps are Unix seconds and start at zero. Counters reset on restart or successful reload. Multiple bots add a numeric
`slot` label in first workflow filename order.
No scrape queries the database or the portal.

| Metric suffix | Meaning |
|---|---|
| `last_poll_timestamp_seconds` | Last successful poll and commit, including empty pages. Failures leave it unchanged. |
| `queue_sample_timestamp_seconds` | Time of the last successful queue query. Check it before relying on queue gauges. |
| `pending_inputs` | Individual messages waiting for preparation, including each message in a deferred batch. Excludes discussion, prepared requests and accepted clarifications. |
| `oldest_input_age_seconds` | Seconds since receipt of the oldest queued message, including messages inside deferred batches. Zero when no timestamp is available. |
| `active_runs` | Dialogs with a run ID. This can include a run awaiting cancellation. |
| `pending_cancellations` | Dialogs awaiting cancellation or reconciliation. |
| `pending_deliveries` | Queued reply parts, including scheduled retries. |
| `delivery_attempts_total` | Attempts to send a message part or command answer, including retries. |
| `delivery_errors_total` | Attempts that failed or returned no confirmation. |
| `delivery_retries_total` | Attempts after the first for a given part. |
| `delivery_discarded_total` | Parts removed from the queue or discarded before a send or retry. Includes resets, lost access, failed predecessors and cancelled progress updates. Counts only committed changes. |

The process samples queue gauges immediately after recovery and 15 seconds
after each query, with a four-second timeout. Failed queries retain the
previous values and timestamp. Delivery counters change at dispatch.

## Run limits and draining

Each workflow reserves up to `max_concurrent_runs` slots (default 10).
A pending submission, active run or cancellation occupies one slot per dialog.
Clarifications use the same slot. Set `draining: true` to pause new runs,
clarifications and submission retries. Polling, cancellations and result
delivery continue. Change it back to `false` and reload to resume queued work.

## Replies

Goldmark parses Markdown. The connector renders headings, emphasis,
strikethrough and code as [Bitrix24 BB codes](https://apidocs.bitrix24.ru/api-reference/chat-bots/chat-bots-v2/imbot.v2/messages/message-formatting.html).
Long answers and unsupported constructs keep their source text.
The connector neutralizes actionable tags except for a [verified personal mention](WORKFLOWS.md#personal-mentions).
The activity indicator updates at most once every 20 seconds per run,
even when the event stream reconnects. After a restart or reload, recovered
runs wait 20 seconds before the first update. Rate limits can suppress it.
The process writes JSON logs.
