# Connect a Bitrix24 Messenger bot

Use Docker with Compose and a working [Orpheus 0.28.0+ deployment](PROCESS.md#orpheus).
The connector polls `imbot.v2.Event.get` over HTTPS. No public listener is required.
Compose runs PostgreSQL and migrations. The host needs no Go, Goose or sqlc installation.

## 1. Configure the connector

Use a [fresh database](STORAGE.md#database-migrations) for the first 0.3 start.
Run these commands from the repository root. Keep existing workflows under
their current names. The sample is only for a directory with no workflows.

```sh
[ -e .env ] || install -m 600 .env.example .env
mkdir -p workflows.local
if [ -z "$(find workflows.local -maxdepth 1 -type f -name '*.md' ! -name '.*' ! -name '#*' -print -quit)" ]; then
  cp workflows/assistant.md workflows.local/
fi
```

In Bitrix24, open **Developers → Other → Incoming webhook**. Grant only
`imbot`, save the webhook and [check API access](https://apidocs.bitrix24.ru/api-reference/chat-bots/chat-bots-v2/imbot.v2/revision-get.html).
For [delivery recovery](STORAGE.md#delivery-recovery), the portal must honor
[`fields.templateId`](https://apidocs.bitrix24.com/api-reference/chat-bots/chat-bots-v2/imbot.v2/messages/chat-message-send.html).
After registration on an older portal, send the same test message twice with one
lowercase UUIDv4. Both calls must return the same message ID.
Fill in `.env`. Keep secrets out of Git and logs.

| Variable | Value |
|---|---|
| `B24_WEBHOOK_URL` | Full webhook URL, e.g. `https://portal.example/rest/1/<secret>/`, without a method name |
| `B24_BOT_TOKEN` | Generate once with `openssl rand -hex 16` or reuse the registered bot's token |
| `POSTGRES_PASSWORD` | Run `openssl rand -hex 32` for a new connector database |
| `ORPHEUS_BASE_URL` | Orpheus API origin reachable from the container, without `/api/v1` |
| `ORPHEUS_API_KEY` | One service key from Orpheus `PUBLIC_API_KEYS`, without the `Bearer` prefix |
| `B24_LANGUAGE` | Connector replies in `en` (default) or `ru` |
| `B24_RETENTION_DAYS` | [Delivery record retention](STORAGE.md#retention) in days, default `30` |
| `B24_IMAGE` | Shared by the connector and migrations. [Select the image](#3-start-with-docker-compose) before starting either service |
| `AGENTBOX_API_KEY` | Optional. Enables [file clarifications during a run](WORKFLOWS.md#restore-and-clarify) with a configured file service |
| `AGENTBOX_API_URL` | Optional custom AgentBox API endpoint |

### Reach Orpheus in another Compose project

If Orpheus runs on a separate Docker network, add the following to
`compose.override.yaml`. Use the actual network name and set `ORPHEUS_BASE_URL`
to match the API service, e.g. `http://api:8000` for a service named `api`.

```yaml
services:
  connector:
    networks: [default, core]
networks:
  core:
    external: true
    name: replace_with_orpheus_network
```

## 2. Register the bot and commands

If the bot and all five commands exist, keep its ID and token and skip to step 3.
If a command is missing, replace the entire `bot_id=$(...)` block below
with your bot ID, for example `bot_id=456`. Keep only the missing
`register_command` calls. Never run `Bot.register` again for that bot.

For a new bot, replace `my_team_orpheus` with a unique code. For
[group discussion](WORKFLOWS.md#group-discussion), change `type` to
`supervisor` here and in the workflow. Use Bash, curl 8.3+ and jq.
Only source a trusted, shell-compatible `.env`.

```bash
(
  set -euo pipefail
  source ./.env
  : "${B24_WEBHOOK_URL:?}" "${B24_BOT_TOKEN:?}"
  export B24_WEBHOOK_URL="${B24_WEBHOOK_URL%/}"

  b24() {
    curl -sS --fail-with-body --variable %B24_WEBHOOK_URL \
      --expand-url "{{B24_WEBHOOK_URL}}/imbot.v2.$1" --json @- |
      jq -e '.result // error(.error // "Missing result")'
  }

  bot_id=$(b24 Bot.register <<EOF | jq -er '.bot.id | numbers'
  {"fields": {
    "code": "my_team_orpheus",
    "botToken": "$B24_BOT_TOKEN",
    "type": "bot",
    "eventMode": "fetch",
    "properties": {"name": "Orpheus"}
  }}
EOF
  )
  echo "bot_id: $bot_id"

  register_command() {
    b24 Command.register <<EOF | jq -er --arg cmd "/$1" '
      .command | if .command == $cmd and .hidden == false and .common == false
      then .command else error("Check visibility and scope for " + $cmd) end'
    {
      "botId": $bot_id,
      "botToken": "$B24_BOT_TOKEN",
      "fields": {
        "command": "$1", "common": false, "hidden": false,
        "title": {"en": "$2", "ru": "$3"}
      }
    }
EOF
  }
  register_command id "Show user and chat IDs" "Показать ID пользователя и чата"
  register_command help "List commands" "Показать команды"
  register_command status "Show task status and token usage" "Показать статус и расход токенов"
  register_command stop "Stop the task" "Остановить задачу"
  register_command new "Reset the conversation" "Сбросить диалог"
)
```

Expect a numeric [bot ID](https://apidocs.bitrix24.ru/api-reference/chat-bots/chat-bots-v2/quick-start.html)
and [five commands](https://apidocs.bitrix24.ru/api-reference/chat-bots/chat-bots-v2/imbot.v2/commands/command-register.html)
visible in the command menu only in chats with the bot. Registration leaves
existing commands unchanged. Use [Command.update](https://apidocs.bitrix24.com/api-reference/chat-bots/chat-bots-v2/imbot.v2/commands/command-update.html)
to correct a hidden command.

## 3. Start with Docker Compose

Edit the YAML between the two `---` lines in your workflow file under `workflows.local/`.
Set `bitrix24.bot_id` to the bot ID and use active Orpheus names for `profile`
and `sandbox_template`. On first install leave both access lists empty.
Keep the file readable by UID 65532. Stop any other process polling this bot.

Choose one image in `.env`. Run `unset B24_IMAGE` in your shell first so
an exported value cannot override the file.

- **Local build.** Replace any old tag with `B24_IMAGE=orpheus-b24:local`
  and run `make image`. Building the image does not change the Compose setting.
- **Published image.** Use the matching `compose.yaml`, set
  `B24_IMAGE=retailcrm/orpheus-b24:<version>` without the leading `v`
  and run `docker compose pull`.

Run `docker compose config --images` before starting. Stop if it lists an
old connector image. Running 0.2 migrations on the new volume creates a
schema that 0.3 cannot use.

```sh
docker compose run --rm --no-deps connector check &&
docker compose run --rm --no-deps connector validate &&
docker compose up -d &&
docker compose ps -a
```

- `check` reads local settings. `validate` checks the Orpheus catalog and bot.
  Both exit with code 0 on success and may print nothing.
- Wait for `migrate` to exit with code 0 and both `b24-db` and `connector` to
  become healthy. Run these checks twice on the Docker host, ten seconds apart.
  Expect HTTP 200 and an increasing [poll timestamp](PROCESS.md#health-and-metrics).

```sh
curl -fsS -o /dev/null -w '%{http_code}\n' http://127.0.0.1:8083/readyz
curl -fsS http://127.0.0.1:8083/metrics | grep '^orpheus_b24_last_poll_timestamp_seconds'
```

## 4. Grant access and test

1. Send `/id` in a private chat with the bot. Copy your **user ID**.
2. Set `allowed_user_ids: [12]` in your workflow file, replacing
   `12` with your ID. Keep `allowed_chat_ids: []` for private chats only.
3. Run `docker compose kill -s HUP connector` to reload the workflow.
4. Send `/help` to see all five commands. Ask a short question and check
   the answer in chat and the completed run in Orpheus.

After editing `.env` or changing bot connections, run
`docker compose up -d --force-recreate connector`. The connector and
database restart with the host unless you stopped them manually.

See [group access](WORKFLOWS.md#routing) and [troubleshooting](STORAGE.md).

## Commands

Select a native bot command. A command in quoted or forwarded text has no effect.
The bot answers private commands directly. In groups it sends an ordinary
reply to avoid the command response time limit. If Bitrix24 reports that
the original message is missing, the bot can reply without the quote.

| Command | Result |
|---|---|
| `/id` | Shows the caller's user and chat IDs without starting an agent. Works before access is granted. |
| `/help` | Lists all commands. |
| `/status` | Shows progress and, for an existing session, the profile and token usage. |
| `/stop` | Requests cancellation and clears the chat queue for everyone. Keeps history. A finished answer can still arrive. |
| `/new` | Resets the chat for everyone, cancels work and drops pending replies. Does not recall delivered messages. |

Only `/id` is public. Allowed users share one group conversation. Private chats
stay separate. During a task the agent can receive text and [file clarifications](WORKFLOWS.md#restore-and-clarify).
Unsent requests wait in the queue. For a clarification already submitted,
the [delivery result](STORAGE.md#clarifications) determines whether it can move to another run.
