# Personal Assistant Suite

A set of personal assistants that read your Telegram and Slack messages, decide which of them are tasks, and collect those tasks in one dashboard. You can close a task from the dashboard, or by reacting in Slack.

## How it works

1. **Read.** The Telegram and Slack services read the chats and channels you point them at. Slack uses your user token, Telegram uses your own session.
2. **Filter.** Each new message goes to an LLM (OpenRouter or OpenAI, with NVIDIA NIM as an option). It decides whether the message is a task, gives it a priority from 1 to 5 and a short reason. Messages that are not tasks are skipped. Without an LLM key, the services still run and fall back to a simple rule.
3. **Store.** Tasks go into one shared Postgres database. Telegram and Slack write to the same tables.
4. **Show.** The dashboard reads the database through its FastAPI backend and shows open tasks, the pending queue, and the archive.
5. **Close.** You can close a task on the dashboard. The Telegram service picks the command up from the database within about 15 to 30 seconds and closes the task. In Slack, reacting to a message with the close emoji (`white_check_mark` by default) closes the task. Closing marks a task as done; it does not delete it from the database.

## Components

| Folder | What it does | Details |
|---|---|---|
| [`telegram_assistant/`](telegram_assistant/README.md) | Reads Telegram chats, classifies messages, writes tasks to Postgres | Telegram user session, LLM filter |
| [`slack_bot/`](slack_bot/README.md) | Reads Slack channels and DMs, classifies messages, tracks threads and reactions | Slack user token and bot token |
| [`dashboard/`](dashboard/README.md) | Web dashboard: `backend/` (FastAPI) and `frontend/` (Vite + React) | Reads Postgres, sends close commands |
| [`telegram_manager/`](telegram_manager/README.md) | Telegram bot for managing tasks | Works on its own |

## Setup

1. Create a Postgres database and set the `PG*` variables.
2. Copy `.env.example` to `.env` and fill in the values. Do not commit `.env`.
3. Start the services you need. Each folder's README has its own run steps.

Every service reads its settings from environment variables. See `.env.example` for the full list.

## Privacy and security

These assistants act as you. The Slack user token can read your channels and DMs, and the Telegram session can read your chats. Run them only on your own accounts, and never share your `.env`, `*.session` files, or state files. `.gitignore` already excludes them, but check before every push.

The LLM sees the text of the messages it classifies. If that matters for your chats, pick a provider you trust or run a local model.

## Status

This project is a personal tool, not a hosted service. Some names and workflow details from its original setup are still in the code and will be made configurable.
