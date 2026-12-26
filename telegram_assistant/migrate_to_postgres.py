"""
migrate_to_postgres.py — РАЗОВЫЙ скрипт переноса данных телеграм-бота
из локальных JSON-файлов в Postgres (assistant_db, таблицы tg_*).

ВАЖНО:
  - Этот скрипт НИЧЕГО не удаляет из JSON-файлов. Он их только читает.
  - Можно запускать, пока bot.py продолжает работать на JSON — это
    отдельный одноразовый процесс, он не трогает state.json во время
    своей работы (только читает).
  - Безопасно запускать повторно: перед заливкой делает TRUNCATE нужных
    tg_* таблиц, чтобы не задвоить данные при повторном запуске.

Положи этот файл В ТУ ЖЕ ПАПКУ, что и state.json (рядом с bot.py):
  C:\\Users\\acs11\\Desktop\\telegram_assistant\\migrate_to_postgres.py

Перед запуском убедись, что в .env (в той же папке) есть:
  PGHOST=127.0.0.1
  PGPORT=5432
  PGDATABASE=assistant_db
  PGUSER=postgres
  PGPASSWORD=...

Запуск:
  py -3.12 -m pip install asyncpg python-dotenv --break-system-packages
  py -3.12 migrate_to_postgres.py

После запуска скрипт распечатает сводку: сколько строк перенесено
в каждую таблицу. Проверь эти числа против того, что видно в DataGrip.
"""

import asyncio
import json
import os
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional

import asyncpg
from dotenv import load_dotenv

load_dotenv()

STATE_FILE              = "state.json"
PROCESSED_MSG_FILE      = "processed_msgs.json"
TASK_NOTIFICATIONS_FILE = "task_notifications.json"


def _to_dt(s) -> Optional[datetime]:
    """Та же логика, что в tg_db.py — парсит ISO-строку в aware datetime."""
    if s is None:
        return None
    if isinstance(s, datetime):
        if s.tzinfo is None:
            return s.replace(tzinfo=timezone.utc)
        return s
    try:
        dt = datetime.fromisoformat(s)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt
    except (ValueError, TypeError):
        return None


def load_state_json() -> dict:
    """Копия логики load_state() из bot.py — читает state.json (с fallback на .bak)."""
    for path in [STATE_FILE, STATE_FILE + ".bak"]:
        if Path(path).exists():
            with open(path, "r", encoding="utf-8") as f:
                data = json.load(f)
            if "tasks" not in data:
                data["tasks"] = {}
            if "last_outgoing" not in data:
                data["last_outgoing"] = {}
            return data
    print(f"⚠️  Не найден {STATE_FILE} — пропускаю pending/tasks/last_outgoing")
    return {"pending": {}, "tasks": {}, "last_outgoing": {}}


def load_processed_msgs_json() -> list[str]:
    if not Path(PROCESSED_MSG_FILE).exists():
        print(f"⚠️  Не найден {PROCESSED_MSG_FILE} — пропускаю")
        return []
    data = json.loads(Path(PROCESSED_MSG_FILE).read_text(encoding="utf-8"))
    return data if isinstance(data, list) else []


def load_task_notifications_json() -> tuple[dict, dict, list[str]]:
    """Возвращает (single, batch, reminders_sent), как хранится в файле."""
    if not Path(TASK_NOTIFICATIONS_FILE).exists():
        print(f"⚠️  Не найден {TASK_NOTIFICATIONS_FILE} — пропускаю")
        return {}, {}, []

    data = json.loads(Path(TASK_NOTIFICATIONS_FILE).read_text(encoding="utf-8"))
    if not isinstance(data, dict):
        return {}, {}, []

    if "single" in data:
        single = {k: v for k, v in data.get("single", {}).items() if v}
        batch  = {k: v for k, v in data.get("batch", {}).items()
                  if isinstance(v, list) and v}
    else:
        # старый формат миграции (на случай если файл из ещё более старой версии)
        single = {}
        for k, v in data.items():
            if isinstance(v, str):
                single[k] = v
            elif isinstance(v, dict):
                single[k] = v.get("task_key", "")
        single = {k: v for k, v in single.items() if v}
        batch = {}

    reminders = data.get("reminders_sent", [])
    reminders = reminders if isinstance(reminders, list) else []

    return single, batch, reminders


async def migrate():
    pool = await asyncpg.create_pool(
        host=os.getenv("PGHOST", "127.0.0.1"),
        port=int(os.getenv("PGPORT", "5432")),
        database=os.getenv("PGDATABASE", "assistant_db"),
        user=os.getenv("PGUSER"),
        password=os.getenv("PGPASSWORD"),
        min_size=1,
        max_size=3,
    )
    print("✅ Подключились к Postgres")

    state = load_state_json()
    pending = state.get("pending", {})
    tasks = state.get("tasks", {})
    last_outgoing = state.get("last_outgoing", {})
    processed = load_processed_msgs_json()
    single_notif, batch_notif, reminders = load_task_notifications_json()

    print(f"\n📂 Прочитано из JSON:")
    print(f"   pending:              {len(pending)}")
    print(f"   tasks:                {len(tasks)}")
    print(f"   last_outgoing:        {len(last_outgoing)}")
    print(f"   processed_msgs:       {len(processed)}")
    print(f"   task_notifications:   {len(single_notif)} single + {len(batch_notif)} batch")
    print(f"   reminders_sent:       {len(reminders)}")

    async with pool.acquire() as conn:
        async with conn.transaction():
            # ── pending ──────────────────────────────────────────────
            await conn.execute("TRUNCATE tg_pending")
            if pending:
                rows = [
                    (
                        k,
                        int(v["chat_id"]), int(v["msg_id"]),
                        v.get("name"), float(v.get("priority", 3)),
                        v.get("reason"), bool(v.get("needs_reply", True)),
                        _to_dt(v.get("msg_date")),
                        _to_dt(v.get("timestamp")) or datetime.now(timezone.utc),
                    )
                    for k, v in pending.items()
                ]
                await conn.executemany(
                    """
                    INSERT INTO tg_pending
                        (key, chat_id, msg_id, name, priority, reason, needs_reply, msg_date, created_at)
                    VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)
                    """,
                    rows,
                )
            print(f"\n✅ tg_pending: вставлено {len(pending)}")

            # ── tasks ────────────────────────────────────────────────
            await conn.execute("TRUNCATE tg_tasks")
            if tasks:
                rows = [
                    (
                        k,
                        int(v["chat_id"]), int(v["msg_id"]),
                        v.get("chat_name"), v.get("task_summary"),
                        float(v.get("priority", 3)),
                        _to_dt(v.get("msg_date")),
                        _to_dt(v.get("timestamp")) or datetime.now(timezone.utc),
                    )
                    for k, v in tasks.items()
                ]
                await conn.executemany(
                    """
                    INSERT INTO tg_tasks
                        (key, chat_id, msg_id, chat_name, task_summary, priority, msg_date, created_at)
                    VALUES ($1,$2,$3,$4,$5,$6,$7,$8)
                    """,
                    rows,
                )
            print(f"✅ tg_tasks: вставлено {len(tasks)}")

            # ── last_outgoing ────────────────────────────────────────
            await conn.execute("TRUNCATE tg_last_outgoing")
            if last_outgoing:
                rows = [
                    (str(cid), _to_dt(ts) or datetime.now(timezone.utc))
                    for cid, ts in last_outgoing.items()
                ]
                await conn.executemany(
                    "INSERT INTO tg_last_outgoing (chat_id, sent_at) VALUES ($1, $2)",
                    rows,
                )
            print(f"✅ tg_last_outgoing: вставлено {len(last_outgoing)}")

            # ── processed_msgs ───────────────────────────────────────
            await conn.execute("TRUNCATE tg_processed_msgs")
            if processed:
                await conn.executemany(
                    "INSERT INTO tg_processed_msgs (key) VALUES ($1)",
                    [(k,) for k in processed],
                )
            print(f"✅ tg_processed_msgs: вставлено {len(processed)}")

            # ── task_notifications (single + batch) ─────────────────
            await conn.execute("DELETE FROM tg_task_notifications")
            await conn.execute("DELETE FROM tg_batch_notifications")
            await conn.execute("DELETE FROM tg_reminders_sent")

            if single_notif:
                await conn.executemany(
                    """
                    INSERT INTO tg_task_notifications (notification_msg_id, task_key, is_batch)
                    VALUES ($1, $2, FALSE)
                    """,
                    [(mid, tk) for mid, tk in single_notif.items()],
                )
            print(f"✅ tg_task_notifications: вставлено {len(single_notif)}")

            if batch_notif:
                rows = []
                for mid, keys in batch_notif.items():
                    for pos, tk in enumerate(keys):
                        rows.append((mid, pos, tk))
                if rows:
                    await conn.executemany(
                        """
                        INSERT INTO tg_batch_notifications (notification_msg_id, position, task_key)
                        VALUES ($1, $2, $3)
                        """,
                        rows,
                    )
                print(f"✅ tg_batch_notifications: вставлено {len(rows)}")
            else:
                print("✅ tg_batch_notifications: вставлено 0")

            if reminders:
                await conn.executemany(
                    "INSERT INTO tg_reminders_sent (task_key) VALUES ($1)",
                    [(tk,) for tk in reminders],
                )
            print(f"✅ tg_reminders_sent: вставлено {len(reminders)}")

    await pool.close()
    print("\n🎉 Миграция завершена. Проверь данные в DataGrip:")
    print("   SELECT count(*) FROM tg_pending;")
    print("   SELECT count(*) FROM tg_tasks;")
    print("\nJSON-файлы НЕ изменены и НЕ удалены — bot.py продолжит на них работать,")
    print("пока ты не переключишь его на Postgres отдельным патчем.")


if __name__ == "__main__":
    asyncio.run(migrate())