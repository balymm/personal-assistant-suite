# 🤖 Telegram Userbot — Work Assistant

A userbot built on **Telethon** and **OpenAI**. It watches incoming messages, sets priorities and detects tasks. All notifications go to a separate service channel inside Telegram.

---

## Features

- **Automatic scanning** — periodically checks incoming messages across all dialogs
- **Chat prioritization** — scores each unread message and assigns a priority (1–5)
- **Task detection** — recognizes requests and tasks (via AI or heuristics) and stores a short description
- **Batch notifications** — groups several new tasks into one numbered message
- **Quick closing** — reply to a notification with `done 1`, `ready 2`, `готово 3`, etc.
- **Dashboard** — a live message in the service channel, updated automatically when the state changes
- **AI analysis** — OpenAI GPT-4o-mini (or heuristics without an API key)
- **Commands** — `/tasks`, `/taskdone`, `/done`, `/stats`, `/clear`, `/scan`
- **Privacy** — message text is never written to disk, only metadata

---

## Installation

**Requirements:** Python 3.11+

```bash
pip install -r requirements.txt
```

---

## Configuration

Create a `.env` file next to the script:

```env
API_ID=12345678
API_HASH=your_api_hash_here
OPENAI_KEY=your_openai_key_here
```

### Where to get API_ID and API_HASH

1. Go to [my.telegram.org](https://my.telegram.org)
2. Log in with your phone number
3. Open **API development tools**
4. Create an application and get `api_id` and `api_hash`

### Extra .env parameters (optional)

| Parameter | Default | Description |
|---|---|---|
| `SESSION` | `my_session` | Telethon session file name |
| `OPENAI_MODEL` | `gpt-4o-mini` | OpenAI model |
| `USE_AI` | `false` | Enable AI analysis (`true`/`false`) |
| `DRY_RUN` | `false` | Test mode: state is not written to disk (`true`/`false`) |
| `DIALOGS_LIMIT` | `200` | Maximum number of dialogs to scan |
| `MAX_AI_CALLS_PER_RUN` | `50` | Limit of OpenAI calls per scan run |
| `RESCAN_INTERVAL` | `300` | Automatic rescan interval (seconds) |
| `DASHBOARD_UPDATE_INTERVAL` | `8` | Maximum interval between dashboard updates (seconds) |
| `DASHBOARD_DEBOUNCE_SEC` | `2` | Debounce delay before updating the dashboard (seconds) |
| `SERVICE_CHAT_TITLE` | `🤖 Work Assistant` | Name of the service channel for notifications |
| `DASHBOARD_TOP_N` | `10` | Maximum number of pending chats shown in the dashboard |
| `BURST_LIMIT` | `50` | Message limit in "burst" mode |

---

## Running

```bash
# Normal start
python bot.py

# Test mode: state.json is not written to disk, only logged
python bot.py --dry-run
```

On the first run, Telethon asks for your phone number and the confirmation code. This is standard user authorization. The session is saved to `my_session.session`, so you will not need to log in again.

**On start, the bot:**
1. Creates the service channel if it does not exist
2. Sends a welcome message
3. Creates or updates the dashboard
4. Starts background tasks: dialog scanning and dashboard updates
5. Starts listening for incoming messages and replies to notifications

---

## Service channel

On start, the bot finds or creates a private channel named by `SERVICE_CHAT_TITLE`. It receives:

- 📊 **Dashboard**: a live summary of priorities and found tasks (updated when the state changes)
  - Shows the top 10 pending chats with urgency indicators (🔴 urgent, 🟡 medium, ⚪ low)
  - Shows all found tasks with their sources
  - One message, edited as the state changes

- 📌 **New task notifications**
  - One new task → a single notification
  - Several new tasks → one batch notification with a list
  - Each task gets a number for closing it by reply (`done 1`, `done 2`, etc.)
  - After a task is closed, the batch notification is updated or deleted

---

## Closing tasks

### By replying to a notification (recommended)

When the bot sends a notification about a new task, reply with one of:

```
done 1
done 2
сделано 3
готово 2
выполнено 1
ок 1
okay
OK
закрыто 1
*
```

The bot closes the matching task in the list and updates the dashboard.

### By commands

Send the command **to yourself** or **in the service channel**:

| Command | Description |
|---|---|
| `/tasks` | List of found tasks with numbers and sources |
| `/taskdone <number>` | Remove a task from the list (for example `/taskdone 2`) |
| `/done <name>` | Remove a chat from pending by its name (for example `/done Ivan`) |
| `/stats` | Statistics: pending, tasks, AI calls, cache, top 5 by priority |
| `/clear` | Clear the whole pending list (careful!) |
| `/scan` | Start an extra scan of dialogs |

---

## Files

| File | Description |
|---|---|
| `bot.py` | Main script (userbot logic) |
| `.env` | Secrets and configuration (do not commit!) |
| `my_session.session` | Telethon session (created automatically on first run) |
| `state.json` | Current state: pending chats and found tasks (metadata only) |
| `state.json.bak` | Backup of `state.json` |
| `processed_msgs.json` | List of processed messages (only their IDs, for deduplication) |
| `dashboard_msg_id.txt` | ID of the current dashboard message (so it is edited instead of recreated) |

---

## Privacy

The bot **does not store message text** in any file:

- `state.json` keeps only `chat_id`, `msg_id`, chat name, priority, timestamp and a short AI task description
- The AI cache stores `SHA256(text) → result`, so the text itself never goes into the cache
- After analysis, the message text is released from memory right away

---

## Stopping

`Ctrl+C` — the bot exits cleanly: it cancels background tasks, saves the state and updates the dashboard message.
