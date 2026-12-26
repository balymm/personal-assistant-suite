"""
get_dm_channel_id.py — разовый скрипт, чтобы получить правильный ID
DM-канала между ботом (BOT_TOKEN) и тимлидом (MY_SLACK_USER_ID).

Зачем: conversations.history / reactions_get / chat.update ожидают ID
КАНАЛА (DM-канал тоже имеет свой ID, начинается на "D"), а не ID
ПОЛЬЗОВАТЕЛЯ (начинается на "U"). Если в .env под ASSISTANT_CHANNEL_ID
сейчас стоит user ID — это и есть причина 'channel_not_found'.

Запуск:
    python get_dm_channel_id.py

Скрипт прочитает BOT_TOKEN и MY_SLACK_USER_ID из .env (тех же переменных,
что использует slack_assistant.py), вызовет conversations.open и выведет
правильный channel ID. Этот ID нужно вставить в .env как ASSISTANT_CHANNEL_ID.
"""

import os
import sys

from dotenv import load_dotenv
from slack_sdk import WebClient
from slack_sdk.errors import SlackApiError

load_dotenv()

BOT_TOKEN = os.getenv("SLACK_BOT_TOKEN", "")
MY_USER_ID = os.getenv("MY_SLACK_USER_ID", "")
CURRENT_ASSISTANT_CHANNEL = os.getenv("ASSISTANT_CHANNEL_ID", "")


def main() -> None:
    if not BOT_TOKEN or not BOT_TOKEN.startswith("xoxb"):
        print("❌ SLACK_BOT_TOKEN не задан или не начинается на 'xoxb-' в .env")
        sys.exit(1)

    if not MY_USER_ID or not MY_USER_ID.startswith("U"):
        print("❌ MY_SLACK_USER_ID не задан или не похож на user ID (должен начинаться на 'U') в .env")
        sys.exit(1)

    print(f"Текущий ASSISTANT_CHANNEL_ID в .env: {CURRENT_ASSISTANT_CHANNEL!r}")
    print(f"Ищу/открываю DM-канал между ботом и пользователем {MY_USER_ID}...\n")

    client = WebClient(token=BOT_TOKEN)

    try:
        r = client.conversations_open(users=MY_USER_ID)
    except SlackApiError as e:
        print(f"❌ Ошибка при вызове conversations.open: {e}")
        if "missing_scope" in str(e):
            print(
                "   Боту не хватает скоупа im:write (он обычно уже есть, "
                "судя по 'provided': 'chat:write,im:write' в логах — "
                "если ошибка именно missing_scope, перепроверь Bot Token Scopes)."
            )
        if "not_authed" in str(e) or "invalid_auth" in str(e):
            print("   Похоже, BOT_TOKEN недействителен — проверь .env.")
        sys.exit(1)

    channel_id = r["channel"]["id"]
    is_new = r["channel"].get("is_im", False)

    print("✅ Готово!")
    print(f"   Правильный ASSISTANT_CHANNEL_ID: {channel_id}")
    print(f"   (тип канала: {'DM' if is_new else 'неизвестно'})\n")

    if channel_id == CURRENT_ASSISTANT_CHANNEL:
        print("⚠️  Этот ID совпадает с тем, что уже в .env — значит проблема не в этом.")
    else:
        print("👉 Замени в .env строку:")
        print(f"   ASSISTANT_CHANNEL_ID={channel_id}")
        print("   (вместо текущего значения)")
        print("\nПосле замены — перезапусти бота.")


if __name__ == "__main__":
    main()