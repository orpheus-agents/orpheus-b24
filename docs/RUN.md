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
