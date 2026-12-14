# Test Discord server

How to run Cholobots against a separate Discord server and the local Supabase stack, so commands can be tried without touching production.

**Optional.** Only a manual smoke test (`python cholobots.py` / `make run`) needs this server and a real bot token. The automated tests never connect to Discord: unit tests don't import the bot, and the integration tests (story #51) and CI (story #35) use a dummy `DISCORD_TOKEN` with faked Discord objects.

## 1. Discord application (one-time, Jon)

1. Create the test server first: in the Discord app, click **+** at the bottom of the server list, then **Create My Own**, then **For me and my friends**. You need Manage Server on it (the owner has it) to add the bot.
2. In the [Discord Developer Portal](https://discord.com/developers/applications), click **New Application** and give it a name that is clearly not production (for example `Cholobots Test`).
3. On the application's **Bot** page, turn on the privileged **Message Content Intent** and save. `cholobots.py` sets `intents.message_content = True`; without the toggle no `!` command is seen. Click **Reset Token** to get the token for step 5.
4. Invite the bot to the test server:
   1. Open the application's **OAuth2** page and scroll to **OAuth2 URL Generator**.
   2. Under **Scopes**, tick only `bot`. The **Bot Permissions** grid and the **Generated URL** appear only after a scope is ticked.
   3. Under **Bot Permissions**, tick View Channels, Send Messages, Read Message History, Embed Links, Attach Files and Add Reactions. If an **Integration Type** choice is shown, pick **Guild Install**.
   4. Copy the **Generated URL** and open it in a browser logged in to the Discord account that owns the test server.
   5. On the authorization page, choose the test server under **Add to server**, click **Continue**, leave the listed permissions on, click **Authorize**, and complete the captcha if one appears.
   6. The bot now appears in the test server's member list, offline until it is started with its token.
5. Store the test bot's token from step 3 (it becomes `DISCORD_TOKEN`) outside the repo. With Jon's dev-env vault (`~/work/utils/jon-dev-env`), run `dv set project/cholobots-test-discord DISCORD_TOKEN` and paste the token at the hidden prompt; `dv list project/cholobots-test-discord` shows the names it holds, never the values. Don't load it from `.envrc`: agent sessions run in this checkout and must not hold the token. Section 5 loads it for the one command that starts the bot.

## 2. Server layout

Jon's test server is **Uncle Jon's Garage** (server id `1328838855474024499`), with the test bot **Cholobots Test App** (user id `1576995200902111382`). Ids are not secrets. Another developer creating their own server uses the same channel names.

| Channel | Purpose | Id |
|---|---|---|
| `#general` | everyday commands | `1328838856149172268` |
| `#metiche-time` | `!mtoday` time sessions | `1582153129133084753` |
| `#transportation` | Vueltabot trips; its id goes in `TRANSPORTATION_CHANNEL_ID` | `1582153222532108388` |
| `#receipts-test` | Crudobot receipt flow | `1577055471930573031` |
| `#bot-alerts` | private alert channel for the bots' own error reports (story #456) | `1582153273539039350` |

A private channel works as long as the test bot is added to it with View Channel, Send Messages and Read Message History.

## 3. Test accounts

Test with your own Discord account; no per-person test accounts are kept. Mapping Discord accounts to seed people belongs to the profiles that story #40 adds.

`DISCORD_USER_TO_PERSON` (`bots/metichebot.py`) only knows the four production ids, so test accounts become `UNKNOWN:<id>` and Metichebot gives each one its own `daily_tasks` key (`unknown:<id>`), starting empty; the seeded `heaven` tasks are not shown to them.

## 4. Rules

- Never invite the production bot to the test server. Two bots would answer every command, one against production data.
- Never put the production token or the hosted Supabase URL or key in a local `.env`.

## 5. Run it

1. `make setup` creates `.venv` and copies `.env.example` to `.env` (an existing `.env` is left alone).
2. `make db-up` starts the local Supabase stack; `make db-reset` rebuilds it from the migrations and seed.
3. `make db-env` prints a `SUPABASE_URL=` and a `SUPABASE_SERVICE_ROLE_KEY=` line; paste both over the matching lines in `.env`. Fill `AI_API_KEY` (or `OPENAI_API_KEY`).
4. Delete the `DISCORD_TOKEN=` line from `.env`. An empty `DISCORD_TOKEN=` overrides the vault token (`.env` wins), and a bare `DISCORD_TOKEN` with no `=` makes the Supabase CLI fail to parse `.env` (`unexpected character "D" in variable name`), which breaks `make db-up`. (Without the vault, paste the token after `DISCORD_TOKEN=` instead and skip the `dv` part of the next step.)
5. Start the bot with the token loaded for that one command: `(eval "$(dv export project/cholobots-test-discord)" && make run)`. `make run` first checks `.env` and refuses to start, listing each problem, when `SUPABASE_URL` is not the local stack or a required secret is empty.
6. Expect these console lines: `✅ ObiJuan loaded`, `✅ Vueltabot loaded`, `✅ Logged in as ...`.
7. Smoke check in `#general`: `!cshow Olive` shows the seeded contact card.

## 6. Troubleshooting

- `RuntimeError: DISCORD_TOKEN is missing`: start the bot through the `dv export` subshell in section 5 (or set it in `.env`), and make sure `.env` has no empty `DISCORD_TOKEN=` line. `AI_API_KEY (or OPENAI_API_KEY) is missing`: set it in `.env` (`config.py`).
- `make db-up` fails with `failed to parse environment file` / `unexpected character ... in variable name`: `.env` has a line with no `=`; delete it.
- Supabase client errors at import: `SUPABASE_URL` or the key is empty. Chismebot, Guardabot and Crudobot create their client unguarded.
- A non-integer or empty `TRANSPORTATION_CHANNEL_ID` makes Vueltabot fail to load (`[STARTUP ERROR] Vueltabot failed` in the log, no `!tengo`/`!vuelta` commands); the other personas and pings keep working. Use an integer (`0` if unused).
- Commands ignored: the Message Content Intent is off.
- A value you exported in the shell is ignored: `.env` wins (`load_dotenv(override=True)`).

## 7. Listener caveat for testers

Once `!mtoday` is set up in a channel, any non-`!` text there from any account becomes a time block. Use a separate channel for other flows.
