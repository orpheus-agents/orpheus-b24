# Connect a Bitrix24 Messenger bot

Use one process, one database and one bot per portal. The connector polls
`imbot.v2.Event.get` over HTTPS. No public listener is required.

1. Check that the portal supports [the bot API](https://apidocs.bitrix24.ru/api-reference/chat-bots/chat-bots-v2/imbot.v2/revision-get.html).
2. Create an incoming REST webhook with the `imbot` scope. Keep its full
   URL in `B24_WEBHOOK_URL`. Do not put it in logs or Git.
3. [Register the bot](https://apidocs.bitrix24.ru/api-reference/chat-bots/chat-bots-v2/quick-start.html) with type `bot` and `eventMode=fetch`.
   Set `B24_BOT_TOKEN` to its token and `bitrix24.bot_id` to the returned ID.
4. [Register](https://apidocs.bitrix24.ru/api-reference/chat-bots/chat-bots-v2/imbot.v2/commands/command-register.html)
   `id`, `help`, `status`, `stop` and `new` with `common=false`.

Use [workflows](WORKFLOWS.md) to grant access. Stop other consumers of the
same bot's event queue before starting the connector.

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
stay separate. During a task the agent can receive a text clarification. If
it cannot accept one, the connector queues the text for another run.
