# Design: when a command fails, the bot says so instead of going quiet

**Story**: #21 (epic #316 Reliable bots, milestone Baseline 1)
**Date**: 2026-12-02
**Status**: Approved

## Story Intent

**Goal**: When a command or a multi-step flow breaks partway (for example the database does not answer), Heaven or Daniel get a short in-character reply saying so and what to do next, instead of silence. A command typed with missing or wrong arguments answers with how to use it, and a mistyped command name suggests the right one.

**Journey**:
1. A person sends a command or a reply inside a flow.
2. Something fails: an exception inside the command, a bad or missing argument, an unknown command name, or a database error inside a listener flow.
3. The bot replies once, in the voice of the bot that owns the command, with what happened and what to do next.
4. The full traceback goes to the server log with a short ref code, the command, the user and the channel. The same ref code is in the reply, so Jon can find the log line.

**Builds on**: the catch-all around `bot.process_commands` in `cholobots.py:on_message` (which never sees errors raised inside commands, because discord.py dispatches those to `on_command_error`), the attachment-command branch's "Simón... the attachment workflow broke" reply, and the commands that already catch their own errors (`!crudoproject`, `!crudoreceipt`, `!crudoclose` options after #8 and #310).

**Out of scope**:
- Retries and all-or-nothing saves (story #25).
- Saved conversations and prompt timeouts, so command flows can survive an error or a restart (story #24).
- Moving blocking calls off the event loop (story #22).
- Alerts to a staff channel or a DM to Jon (later monitoring work under epic #275).
- Scheduler failures (pings, wakeups): they have no person to answer and stay log-only, as today.

**Constraints**: replies are read on a phone; one message, under Discord's 2,000-character limit, no embeds. discord.py prefix commands cannot send ephemeral messages, so replies are visible in the channel.

## People and tenancy

### Heaven and Daniel (known users)
- **Goal**: know when something did not work, and what to do next, without reading Python errors.
- **Where**: any channel a command or flow runs in.
- **Sees**: the in-character reply with a ref code; never an exception type or message.

### Unknown Discord users (test accounts, new crew)
- Same replies as everyone else. Failure handling does not depend on identity.

### Jon
- Reads the server log (Railway) and searches it by ref code.

**Tenancy**: none. Per-business scoping stays with epic #3.

## Commands

No commands are added or renamed.

### Global `on_command_error` (new, in `cholobots.py`)
- Handles every prefix command from all six bots (closure-registered and Cog-based).
- **Owning bot**: taken from the module the failing command's callback lives in (`ctx.command.callback.__module__`: `bots.metichebot` → Metichebot, `bots.chismebot` → Chismebot, `bots.guardabot` → Guardabot, `bots.crudobot` → Crudobot, `bots.obijuan` → Obi Juan, `bots.vueltabot` → Vueltabot, anything else → Cholobots). New commands get the right voice without registration.
- **Variants**:
  - `CommandInvokeError` (anything raised inside a command): failure reply + log.
  - `MissingRequiredArgument`, `BadArgument` (and its subclasses), `TooManyArguments`: usage reply, no ref code, logged at info level without a traceback.
  - `CommandNotFound`: closest-match suggestion (see below).
  - Any other `CommandError`: failure reply + log.
  - A command that already handles its error itself sends nothing extra: the handler only runs for errors that escape the command.
- **Collisions checked**: no new command names.
- **Attachments**: unchanged. The attachment branch's own try/except and its custom reply are removed, so attachment commands get the same owning-bot failure reply.

### `on_message` (modified, `cholobots.py`)
- The `try/except` around `bot.process_commands` stays only as a last-resort log for errors outside command dispatch; its channel reply is removed so a failure never gets two replies.

### Listener guards (modified)
- Chismebot session listener, Crudobot receipt listener, Metichebot time listener: each wraps its per-message database work so a failure replies in that bot's voice and keeps the session open (see Interaction Flows).

## Transcripts

All replies are plain text. The ref code is 6 lowercase hex characters, generated per failure, and printed on the matching log line.

### Command failure (owning bot's voice)

```
Heaven: !cshow Olive
Chismebot: Ay mija, se me cayó el chisme 😩 I couldn't finish `!cshow`.
  If it was saving something, check it before you try again.
  Still broken? Tell Jon: ref `c7f2a1`
```

```
Daniel: !gadd 2x4 qty:10 loc:truck
Guardabot: …my precious didn't make it to the shelf. `!gadd` failed.
  If it was saving something, check it before you try again. Ref `09be44`
```

Every failure reply carries the same neutral safety line, "If it was saving something, check it before you try again." The handler cannot know whether a write half-landed, so it never claims nothing was saved.

### Missing or wrong arguments

```
Daniel: !mdice
Metichebot: Órale, `!mdice` needs a little more:
  `!mdice <reason>`, like `!mdice too tired to start the deck`
```

```
Juan: !accept 12 cuatrocientos
Obi Juan: Ese, the price has to be a number.
  `!accept <quest> <price>`, like `!accept 12 450`
```

The usage line is built from the command's own signature (`!<qualified name> <param> [optional param]`). A command can override it with a hand-written usage and example where the parameter names are unclear (`quest_id` → `quest`, with an example). BadArgument names the parameter that failed.

### Mistyped command

```
Heaven: !mtody
Metichebot: No conozco `!mtody`. Did you mean `!mtoday`?
```

```
Heaven: !blah
Cholobots: No conozco `!blah`. Run `!cholobots` to see who does what.
```

- The suggestion is the closest command name or alias across all bots (`difflib.get_close_matches`, cutoff about 0.75), answered in the voice of the bot that owns the suggested command. No close match → the Cholobots reply.
- Silent for `!stop`: Chismebot's session listener already answers it (`bots/chismebot.py`, the `cancel`/`!cancel`/`stop`/`!stop`/`nevermind` set), so nobody gets two replies. `!cancel` is a real Chismebot command, so `CommandNotFound` never fires for it.

### Database failure inside a listener flow (flow stays open)

```
#leads (during a !lead capture)
Heaven: called back, wants a quote Friday
Chismebot: Ay, that note didn't save 😩 Your lead is still open.
  Send it again, or type `cancel`. Ref `9b31e0`
```

```
#daniel-time (tracked day)
Daniel: framing done, starting drywall
Metichebot: That time block didn't save, mijo. Your day is still running.
  Send it again so I log it. Ref `41d0c3`
```

```
(receipt preview pending)
Heaven: save
Crudobot: Couldn't save that receipt, it's still waiting for you.
  Reply SAVE to try again or CANCEL to drop it. Ref `e2a9f7`
```

The receipt wording follows bug #7's confirmation words (SAVE, CANCEL, DISCARD) once PR #62 merges.

## Interaction Flows

### Command failure
**Trigger**: an exception escapes a prefix command.
**State**: none; the command coroutine has ended.
**Reply ownership**: `on_command_error` only. Listeners do not react to bot messages.
1. discord.py raises `CommandInvokeError` into `on_command_error`.
2. The handler makes a ref code, logs `[COMMAND ERROR ref=<ref>] !<command> by <author> (<author.id>) in #<channel>` plus the traceback of `error.original` to stderr.
3. It replies with the owning bot's failure line.
4. If sending the reply itself fails, it logs that and stops (no retry).

**Command-driven multi-step flows** (`!crudoclose`, `!mtoday` setup, `!lead` menus, Obi Juan prompts): an unexpected error ends the flow with the failure reply, and the person reruns the command. Steps that already catch their own errors keep returning to their menu. Keeping every command flow alive is story #24.

### Usage reply
**Trigger**: `MissingRequiredArgument`, `BadArgument`, `TooManyArguments`.
**Reply**: the owning bot's usage line; no ref code; one info log line without a traceback.

### Unknown command
**Trigger**: `CommandNotFound`.
**Reply**: suggestion or the Cholobots pointer; silence for listener-owned words.
**Log**: none (it is not a fault).

### Listener flows
**Trigger**: a message handled by the Chismebot session listener, the Crudobot receipt listener or the Metichebot time listener, whose database call raises.
**State**: the session dict entry is kept unchanged, so the person can resend the same message.
**Reply ownership**: the listener that raised replies; the other listeners keep their existing filters.
**Cancel**: each flow's existing cancel words still end it (Chismebot `cancel`, receipts CANCEL/DISCARD after #7, Metichebot's own session verbs).
**Timeout**: unchanged (none today; story #24).
**After a redeploy**: unchanged; the in-memory session is gone, as today.

## Help Text

### `!cholobots` change
Add one line at the end of the `!cholobots` text:
"If something breaks, the bot tells you and gives you a ref code. Send that code to Jon."

### Per-bot help
No changes; no commands are added or renamed.

## Voice Notes

One failure opener per bot, kept in a single table in the new error module so they are easy to tune:

| Bot | Failure opener | Usage opener |
|---|---|---|
| Metichebot | "Ay, that didn't go through, mija." | "Órale, `!x` needs a little more:" |
| Chismebot | "Ay mija, se me cayó el chisme 😩" | "Mija, I need more tea for `!x`:" |
| Guardabot | "…my precious didn't make it to the shelf." | "…`!x` needs more:" |
| Crudobot | "Couldn't finish that one, compa." | "`!x` needs more:" |
| Obi Juan | "Ese, the quest board glitched." | "Ese, `!x` goes like this:" |
| Vueltabot | "Híjole, that vuelta broke down 🛻" | "Homie, `!x` goes like this:" |
| Cholobots | "Simón... something broke, but the Cholobots stayed alive." | n/a |

Avoid listener keywords in replies (`cancel`, `stop`, `save`, `yes`, `1`) except where the flow that owns them is telling the person to use them.

## Dashboard changes

None.

## Design Decisions

- **Owning bot's voice**, chosen from the command's module, so new commands need no registration.
- **Plain words plus a ref code**; no exception text in Discord. The ref links the reply to the log.
- **Neutral safety line** ("If it was saving something, check it before you try again") on every failure, because the handler cannot tell whether a write half-landed.
- **Closest-match suggestion** for unknown commands, silent for `!stop`, which a listener already answers.
- **Listener flows stay open** after a failed step so a short outage does not lose the person's place; command-driven flows end with the reply.
- **Usage hints generated from the command signature**, with per-command overrides where names are unfriendly.
- **Log only**; no staff channel or DM.
- **Same replies for unknown users.**

## Open Questions

- ~~Which commands need a hand-written usage override: the implementer lists every command whose generated usage uses internal parameter names (for example `quest_id`) and writes an example for each.~~ **resolved**: overrides (usage and example) for `mdice`, `mping`, `oclockin`, `questcreate`, `accept`, `questinfo`, `setquest`, `sitevisit`, `note`, `update`, `materials`, `oestimate`, `payout`, `ownertime`, `labor`, `questdone`, `paid`; parameter labels for `quest_id`, `accepted_price`, `item_id`, `gig_id`. A unit test fails if an override names a command that does not exist. The example wording is written during implementation from each bot's help text.
- The exact closest-match cutoff is tuned against the real command list in tests, so short commands do not match each other by accident. **deferred to implementation**: start at 0.75; the unit test reads every command name and alias from `bots/*.py` and `cholobots.py` with `ast` and pins known typos (`mtody` → `mtoday`) and non-matches (`blah`).
