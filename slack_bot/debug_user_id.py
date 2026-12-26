"""
resolve_old_mentions.py — одноразовый скрипт.

Проходит по ВСЕМ записям в таблице entities, находит в title любые
сырые <@USERID> (которые остались там, потому что были созданы ДО того,
как resolve_mentions() появился в коде), резолвит каждый уникальный ID
в реальное имя через Slack API (тот же user_client, что использует сам
бот) и обновляет title в Postgres.

Полностью автоматический — никаких ручных кликов по профилям не нужно.

ФИКС (24.06.2026, доп. правка после первого прогона): у некоторых
пользователей Slack не дублирует имя на верхний уровень user-объекта
(user.real_name / user.display_name остаются None), хотя оно реально
есть глубже, в user.profile.real_name / user.profile.display_name.
Первая версия скрипта смотрела только на верхний уровень — из-за этого
"Daria Maksiuta" (U03KE7J9E74) осталась нерезолвленной (просто потеряла
<@...> обёртку, но не превратилась в имя), хотя "Иван Иванов"
(U09P7DXSS7N), у которого верхний уровень был заполнен, резолвился
нормально. Теперь get_user_name() проверяет оба уровня по порядку:
display_name -> real_name -> profile.display_name -> profile.real_name
-> name (юзернейм) -> сам ID как последний fallback.

Запуск:
    cd C:\\Users\\acs11\\Desktop\\slack_bot
    python resolve_old_mentions.py
"""

import asyncio
import os
import re

import asyncpg
from dotenv import load_dotenv
from slack_sdk import WebClient
from slack_sdk.errors import SlackApiError

load_dotenv()

USER_TOKEN = os.getenv("SLACK_USER_TOKEN", "")
user_client = WebClient(token=USER_TOKEN)

_MENTION_RE = re.compile(r"<@([A-Z0-9]+)>")

_user_cache: dict[str, str] = {}


def get_user_name(user_id: str) -> str:
    """Резолвит ID в имя, проверяя несколько уровней вложенности ответа
    Slack API по порядку, потому что не все аккаунты дублируют имя на
    верхний уровень user-объекта — у части пользователей оно есть только
    внутри user.profile."""
    if user_id in _user_cache:
        return _user_cache[user_id]
    try:
        r = user_client.users_info(user=user_id)
        user = r["user"]
        profile = user.get("profile", {}) or {}

        name = (
            user.get("display_name")
            or user.get("real_name")
            or profile.get("display_name")
            or profile.get("real_name")
            or user.get("name")
            or user_id
        )
        _user_cache[user_id] = name
        return name
    except SlackApiError as e:
        print(f"  ⚠ Не удалось получить имя для {user_id}: {e}")
        _user_cache[user_id] = user_id  # fallback — оставляем ID как есть
        return user_id


async def main() -> None:
    schema = os.getenv("PGSCHEMA", "public").strip() or "public"
    ssl_mode = os.getenv("PGSSLMODE")

    pool = await asyncpg.create_pool(
        host=os.getenv("PGHOST", "localhost"),
        port=int(os.getenv("PGPORT", "5432")),
        database=os.getenv("PGDATABASE", "assistant_db"),
        user=os.getenv("PGUSER"),
        password=os.getenv("PGPASSWORD"),
        ssl=ssl_mode if ssl_mode else None,
        min_size=1,
        max_size=2,
        server_settings={"search_path": schema},
    )

    async with pool.acquire() as conn:
        # Берём все записи, где title содержит <@USERID> ИЛИ голый ID без
        # обёртки (на случай повторного запуска после первого неполного
        # прогона — голые ID типа "U03KE7J9E74" без <@...> тоже найдём).
        rows = await conn.fetch(
            "SELECT id, title FROM entities "
            "WHERE title ~ '<@[A-Z0-9]+>' OR title ~ '@U[A-Z0-9]{8,}'"
        )

        if not rows:
            print("Не найдено записей с нерезолвленными ID в title. Всё чисто.")
            await pool.close()
            return

        print(f"Найдено {len(rows)} записей с нерезолвленными упоминаниями.\n")

        # Регэксп для повторного прогона: ловит "@U03KE7J9E74" (без угловых
        # скобок) — то, что осталось от предыдущего неполного резолва.
        _bare_id_re = re.compile(r"@(U[A-Z0-9]{8,})\b")

        updates = []
        for row in rows:
            eid = row["id"]
            old_title = row["title"]

            def _replace_wrapped(m: re.Match) -> str:
                return f"@{get_user_name(m.group(1))}"

            def _replace_bare(m: re.Match) -> str:
                return f"@{get_user_name(m.group(1))}"

            new_title = _MENTION_RE.sub(_replace_wrapped, old_title)
            new_title = _bare_id_re.sub(_replace_bare, new_title)

            if new_title != old_title:
                updates.append((new_title, eid))
                print(f"  {eid}: {old_title!r}\n       -> {new_title!r}\n")

        if updates:
            await conn.executemany(
                "UPDATE entities SET title = $1, updated_at = now() WHERE id = $2",
                updates,
            )
            print(f"✅ Обновлено {len(updates)} записей.")
        else:
            print("Ничего обновлять не нужно (резолв не дал изменений).")

    await pool.close()


if __name__ == "__main__":
    asyncio.run(main())