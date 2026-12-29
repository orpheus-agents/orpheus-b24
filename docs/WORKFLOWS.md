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
