# Workflows and access

Edit the YAML header in `workflows.local/assistant.md`. Write agent instructions below the second `---`. Reference secrets by environment variable name. Compose mounts the directory at `/workflows`. The standalone binary reads `WORKFLOWS_DIR` (default `workflows`).

## Routing

Use `/id` to find user and chat IDs. This example allows users 12 and 19 in private and in group `chat7`.

```yaml
direct_messages: true
allowed_user_ids: [12, 19]
allowed_chat_ids: [7]
```

- Private chats require a listed user and `direct_messages: true`.
- Forwarded messages never start tasks or run commands. Send a new message to the bot and quote the original for context.
- Groups require a listed chat and an explicit user list. **An empty user list lets every human in a listed group start, stop and reset tasks.** A missing or null list is invalid.
- In groups, mention the bot. You can also reply to the bot in the same chat. The first part of the answer quotes the question. An author's edit or deletion applies if the connector receives it before the first dispatch to Orpheus.

Each chat belongs to one workflow. All workflows in a process use the same bot. Moving a chat to another workflow resets its conversation and requests cancellation.

## Agent settings

Set a unique `id`, a `revision` string, an active `profile` and a Linux `sandbox_template`. Use the [sample](../workflows/assistant.md).

- `services` lists tools available directly to the agent.
- `send_commentary_messages` enables progress messages (default off).
- Defaults are 3600 seconds per run and 1,000,000 tokens per session. Override with `run_timeout_seconds` and `max_session_tokens`.

Restart the connector to reload. Changing the revision starts a new session on the next request. Changing only permissions preserves a retained chat's session.


## Incoming files

The example workflow accepts text only. Add this to its YAML header to enable
downloads. Tell the agent to read the JSON at `file_manifest` and report skipped
files. The sandbox needs Python 3.9+ and HTTPS access to the portal.

```yaml
files:
  service: bitrix24
  max_files: 5
  max_file_bytes: 10485760
  max_batch_bytes: 20971520
hook_timeout_seconds: 120
```

These are the default limits. Requests over the count limit trigger a notice
without a run. Oversized files are skipped individually. While the agent is busy,
a file waits with its caption for the next run. Removing `files.service`
disables the hook and starts a fresh session on the next request.

Create a direct Orpheus service matching `files.service`. Provide a description,
the portal origin as its HTTPS endpoint and a nonempty environment (for example
map `B24_PORTAL_HOST` to `endpoint.host`). Map the webhook URL and bot token as
service secrets named `B24_WEBHOOK_URL` and `B24_BOT_TOKEN`. The connector
rejects any agent's `services` list that includes a file service from any
loaded workflow. Multiple workflows may share the same `files.service`.
