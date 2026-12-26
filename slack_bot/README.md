# Personal Slack Work Assistant

A personal Slack agent for one user. It reads the Slack channels and direct messages you have access to, finds work items using heuristics and an LLM, stores its state in PostgreSQL, and posts notifications to a separate Slack channel.

The agent can track:

- tasks addressed to you explicitly;
- questions waiting for your answer;
- decisions, risks and blockers;
- reminders and deadlines;
- tasks that a thread reply suggests are already done;
- stale tasks that have been open for a long time.

## Project structure

```text
slack_assistant.py  # main polling loop, Slack API, notifications, commands
llm.py              # OpenRouter/OpenAI calls and JSON response parsing
db.py               # state storage in PostgreSQL via asyncpg
state.py            # legacy file storage, kept as a compatible API
schema.sql          # PostgreSQL schema for the agent state
requirements.txt    # Python dependencies
.env                # local secrets and settings, do not commit
```

The main file imports `db.py`:

```python
import db as st
```

So the agent's working storage is PostgreSQL, not `state.json`.

## Requirements

- Python 3.10 or newer.
- PostgreSQL with a database created.
- A Slack app with a user token and a bot token.
- At least one LLM key: `OPENROUTER_API_KEY` or `OPENAI_API_KEY`. Without an LLM, the agent keeps running but relies only on heuristics and is less accurate.

## Installation

```bash
python -m venv .venv
.venv\Scripts\activate
pip install -r requirements.txt
```

Create a `.env` file in the project root and fill in the settings. Example:

```env
SLACK_USER_TOKEN=xoxp-...
SLACK_BOT_TOKEN=xoxb-...
MY_SLACK_USER_ID=U1234567890
ASSISTANT_CHANNEL_ID=C1234567890

PGHOST=localhost
PGPORT=5432
PGDATABASE=assistant_db
PGUSER=postgres
PGPASSWORD=postgres
PGSCHEMA=public

OPENROUTER_API_KEY=
OPENAI_API_KEY=

POLL_INTERVAL=300
IGNORE_BEFORE_DAYS=30
DISPLAY_TZ_OFFSET=5
ALLOWED_CHANNELS=
MAX_LLM_BATCH=25
EOD_DIGEST_HOUR_START=17
EOD_DIGEST_HOUR_END=19
EOD_MAX_MESSAGES_PER_CHANNEL=40
EOD_MAX_TOTAL_MESSAGES=400
CLOSE_REACTION_EMOJI=white_check_mark
```

## Setting up PostgreSQL

Create the database named in `PGDATABASE` and apply the schema:

```bash
psql -U postgres -d assistant_db -f schema.sql
```

To keep several people separate in one database, use different PostgreSQL schemas. For example, for a second user:

```bash
python scripts/create_pg_schema.py assistant_other_user
```

Equivalent with `psql`:

```bash
psql -U postgres -d assistant_db -c "CREATE SCHEMA IF NOT EXISTS assistant_other_user;"
psql -U postgres -d assistant_db -c "SET search_path TO assistant_other_user;" -f schema.sql
```

And in the `.env` of that user's agent:

```env
PGSCHEMA=assistant_other_user
```

The schema creates these tables:

- `meta`: global cursors, the timestamp of the last polling cycle, and the timestamp of the dashboard message;
- `cursors`: the last read Slack timestamp for each channel;
- `channels`: short per-channel memory;
- `threads`: per-thread memory;
- `entities`: tasks, questions, decisions, risks and reminders.

## Setting up the Slack app

Open https://api.slack.com/apps and create an app with `Create New App -> From scratch`.

### Bot Token Scopes

The bot token needs permission to send and update messages:

- `chat:write`
- `im:write`

After installing the app, copy the `Bot User OAuth Token` into `SLACK_BOT_TOKEN`.

### User Token Scopes

The user token is used to read channels, direct messages, users and reactions:

- `channels:read`
- `channels:history`
- `groups:read`
- `groups:history`
- `im:read`
- `im:history`
- `mpim:read`
- `mpim:history`
- `users:read`
- `reactions:read`

After installing the app, copy the `User OAuth Token` into `SLACK_USER_TOKEN`. The code expects a user token in the format `xoxp-...`.

### Notification channel

Create a separate channel, for example `#work-assistant`, add the bot to it, and put the channel ID into `ASSISTANT_CHANNEL_ID`.

You can get the channel ID from a Slack link: the part after `/archives/`, for example `C1234567890`.

## Running

```bash
python slack_assistant.py
```

On startup, the agent:

1. Checks `SLACK_USER_TOKEN` with `auth_test`.
2. Loads the state from PostgreSQL.
3. Gets the list of channels and DMs the user can access.
4. Reads new messages from the saved cursors.
5. Buffers candidates for tasks, questions and risks.
6. Sends batches to the LLM.
7. Saves the found entities to PostgreSQL.
8. Updates the dashboard in `ASSISTANT_CHANNEL_ID`.

## How the agent chooses channels

By default, the agent scans all public and private channels, IMs and MPIMs that the user is a member of or that the user token can access.

To limit regular channels, set `ALLOWED_CHANNELS`:

```env
ALLOWED_CHANNELS=team-backend,C1234567890
```

You can list channel names or Slack IDs, separated by commas. Direct messages are processed regardless of `ALLOWED_CHANNELS`.

## Commands in Slack

Send commands as a normal message from your user in the `ASSISTANT_CHANNEL_ID` channel. Slash commands are not configured.

```text
done ID
done ID1 ID2 ID3
close ID
закрыть ID
готово ID
```

Closes one or more entities. You can pass the full ID or a unique part of it.

```text
keep ID
оставить ID
```

Moves a task from `probably_done` back to `open`.

```text
list
list task
list question
list reminder
список
задачи
```

Shows open items.

```text
help
помощь
?
```

Shows a short list of commands.

You can also close a task with a reaction: add `✅` to the agent's notification. The emoji is configurable with `CLOSE_REACTION_EMOJI`; the default is the Slack name `white_check_mark`.

## LLM fallback

`llm.py` tries OpenRouter first, then OpenAI:

1. `OPENROUTER_API_KEY` -> `https://openrouter.ai/api/v1/chat/completions`, model `openrouter/free`.
2. `OPENAI_API_KEY` -> `https://api.openai.com/v1/chat/completions`, model `gpt-4o-mini`.

If both providers are unavailable, the agent logs the fallback and uses heuristics for high-confidence messages.

## Main settings

| Variable | Default | Purpose |
|---|---:|---|
| `SLACK_USER_TOKEN` | empty | User OAuth Token `xoxp-...` for reading Slack |
| `SLACK_BOT_TOKEN` | empty | Bot token `xoxb-...` for notifications |
| `MY_SLACK_USER_ID` | empty | Slack ID of the user the agent works for |
| `ASSISTANT_CHANNEL_ID` | empty | Channel for the dashboard, notifications and commands |
| `PGHOST` | `localhost` | PostgreSQL host |
| `PGPORT` | `5432` | PostgreSQL port |
| `PGDATABASE` | `assistant_db` | Database name |
| `PGUSER` | empty | PostgreSQL user |
| `PGPASSWORD` | empty | PostgreSQL password |
| `PGSCHEMA` | `public` | PostgreSQL schema with the tables of a specific user |
| `POLL_INTERVAL` | `300` | Pause between polling cycles, in seconds |
| `IGNORE_BEFORE_DAYS` | `30` | Do not read very old messages on the first pass |
| `DISPLAY_TZ_OFFSET` | `5` | Local time offset for the dashboard and the end-of-day digest |
| `ALLOWED_CHANNELS` | empty | Allowlist of channels by name or ID |
| `MAX_LLM_BATCH` | `25` | Maximum messages in one LLM batch |
| `EOD_DIGEST_HOUR_START` | `17` | Start of the evening digest window |
| `EOD_DIGEST_HOUR_END` | `19` | End of the evening digest window |
| `EOD_MAX_MESSAGES_PER_CHANNEL` | `40` | Message limit per channel for the end-of-day digest |
| `EOD_MAX_TOTAL_MESSAGES` | `400` | Total message limit for the end-of-day digest |
| `CLOSE_REACTION_EMOJI` | `white_check_mark` | Slack reaction name for closing |
| `OPENROUTER_API_KEY` | empty | Main LLM provider |
| `OPENAI_API_KEY` | empty | Fallback LLM provider |

## Processing logic

```text
Slack polling
  -> filter out system messages and bot messages
  -> heuristic classification SKIP / MAYBE / FORCE
  -> candidate buffer
  -> LLM analysis of the batch
  -> JSON validation
  -> deduplication of open entities
  -> write to PostgreSQL
  -> notification and dashboard update
```

For messages where you are mentioned explicitly, the agent is more likely to choose `FORCE`. For DMs it uses stricter logic and tries to filter out small talk, rhetorical questions and general discussion.

## Entity statuses

- `open`: an active entity;
- `probably_done`: the agent saw a completion signal in the thread but is waiting for confirmation;
- `closed`: closed manually, by reaction, or by the agent's logic.

Entity types:

- `task`
- `question`
- `decision`
- `risk`
- `reminder`

## Installation check

A minimal check without starting the agent:

```bash
python -m py_compile slack_assistant.py llm.py db.py state.py
```

If the dependencies are installed and PostgreSQL is reachable, start it:

```bash
python slack_assistant.py
```

The logs should show a successful Slack authentication and the creation of a PostgreSQL pool.
