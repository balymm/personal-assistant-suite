# Telegram Work Assistant

A Telegram userbot built on Telethon. It scans your dialogs, finds messages that need a reply, extracts tasks, keeps a dashboard in a service chat, and reminds you about stale tasks.

AI analysis is optional. If `USE_AI=false` or no provider key is set, the bot uses its built-in fallback logic.

## Features

- Scanning of incoming messages and dialogs
- A list of pending chats that need a reply
- A separate list of extracted tasks
- A service chat with the dashboard
- Commands for stats, manual scans and closing tasks
- LLM provider fallback chain: NVIDIA NIM, OpenRouter, OpenAI
- `--dry-run` mode that does not write state to disk

## Installation

Requires Python 3.10+.

```bash
python -m venv .venv
.venv\Scripts\activate
pip install -r requirements.txt
```

## Configuration

Create a `.env` file next to `bot.py`.

Minimal configuration:

```env
API_ID=123456
API_HASH=your_telegram_api_hash
SESSION=my_session
USE_AI=false
```

Get `API_ID` and `API_HASH` at `my.telegram.org`.

Optional settings:

```env
# Service chat
SERVICE_CHAT_TITLE=🤖 Work Assistant

# Scanning
DIALOGS_LIMIT=200
RESCAN_INTERVAL=300
MAX_AI_CALLS_PER_RUN=50
TASK_REMINDER_HOURS=48
LOG_LEVEL=INFO

# AI
USE_AI=true

# NVIDIA NIM
NVIDIA_NIM_KEY=your_nvidia_key
NVIDIA_MODEL_1=deepseek-ai/deepseek-v4-flash
NVIDIA_MODEL_2=moonshotai/kimi-k2.6
NVIDIA_MODEL_3=z-ai/glm-5.1

# OpenRouter
OPENROUTER_KEY=your_openrouter_key
OPENROUTER_MODEL=mistralai/mistral-7b-instruct:free

# OpenAI
OPENAI_KEY=your_openai_key
OPENAI_MODEL=gpt-4o-mini
```

## Running

```bash
python bot.py
```

On the first run you will be asked to log in to Telegram. After login, Telethon creates a session file named by the `SESSION` variable.

Dry run, which does not write state files:

```bash
python bot.py --dry-run
```

## Commands

Send these as outgoing messages in Telegram.

```text
/stats              show statistics
/done <name>        remove a chat from pending by part of its name
/clear              clear the whole pending list
/scan               run a manual rescan
/tasks              show extracted tasks
/taskdone <number>  remove a task from the list
/providers          show the active LLM fallback chain
```

To close a task from a notification, reply to the bot's message:

```text
done
done 1
done 2
сделано 3
```

## State files

The bot creates these working files next to the script:

- `state.json`: pending chats and tasks
- `state.json.bak`: backup of the state
- `processed_msgs.json`: processed messages
- `task_notifications.json`: links between notifications and tasks
- `dashboard_msg_id.txt`: ID of the dashboard message
- `<SESSION>.session`: Telegram session file

Do not commit these files to a public repository.

## Privacy

By design, message text is analyzed in memory. Only metadata is saved to state files: chat ID, message ID, chat name, priority, timestamp and a short task description.

If `USE_AI=true`, message text is sent to the selected LLM provider for analysis. Use this mode only if you accept that provider's data handling rules.
