"""
tg_db.py — персистентное хранилище для телеграм userbot-а, на Postgres (asyncpg).

ВАЖНО: в отличие от первой черновой версии, здесь НЕТ синхронных обёрток
вокруг async-запросов (никаких get_event_loop()/run_until_complete внутри
def load_state()). Всё, что трогает БД — async def, и вызывается с await.
Это значит userbot.py придётся поправить в нескольких местах (см. патч
TG_DB_PATCH.txt) — но именно так избегаем гонок и "тихо протухшего кэша".

Используются те же переменные окружения, что и для slack-бота:
PGHOST / PGPORT / PGDATABASE / PGUSER / PGPASSWORD — это ОДНА И ТА ЖЕ БД
assistant_db, просто с отдельными tg_* таблицами, чтобы не пересекаться
с таблицами slack-бота (entities/threads/channels/...).

Хранится только то, что и раньше хранилось на диске:
chat_id, msg_id, name/chat_name, priority, reason, msg_date, timestamp,
task_summary, notification_msg_id↔task_key, reminders_sent, processed msg keys.
Текст сообщений никуда не пишется — как и в исходном state.py.

═══════════════════════════════════════════════════════════════════════════
PATCH NOTE (Dashboard Actions, см. секцию в конце файла):
  Веб-дашборд теперь умеет закрывать задачи. Чтобы не нарушать принцип
  "только бот пишет в tg_tasks/tg_pending" (state.json бота — единственный
  источник истины, save_state() полностью перезатирает таблицы при каждом
  сохранении) — backend дашборда НЕ трогает tg_tasks напрямую. Вместо этого
  он кладёт команду "закрыть task_key X" в новую таблицу
  tg_dashboard_actions. Бот сам, в своём собственном цикле
  (dashboard_commands_loop в userbot.py), читает эти команды и закрывает
  задачу через уже существующую state_remove_task_by_key() — тот же путь,
  что при обычном ручном /taskdone или reply "done".
═══════════════════════════════════════════════════════════════════════════

═══════════════════════════════════════════════════════════════════════════
PATCH NOTE (Archive, см. секцию в конце файла):
  Таблицы tg_tasks/tg_pending полностью перезатираются ботом на каждом
  save_state() (DELETE+INSERT по текущему state.json) — поэтому в них
  нет истории, только текущий снимок. Чтобы можно было посмотреть, что
  и когда было сделано, добавлены ДВЕ ОТДЕЛЬНЫЕ append-only таблицы:
  tg_tasks_archive и tg_pending_archive. Бот пишет туда строку в момент
  закрытия/убирания записи (из любого пути: dashboard, reply "done",
  /taskdone, обычный ответ в чате) — и больше никогда их не трогает.
  ON CONFLICT (key) DO NOTHING защищает от дублей при гонке между
  двумя путями закрытия одной и той же сущности.
═══════════════════════════════════════════════════════════════════════════
"""

import asyncio
import logging
import os
from datetime import datetime, timezone
from typing import Optional

import asyncpg
from dotenv import load_dotenv

load_dotenv()

log = logging.getLogger("tg_db")

# ---------------------------------------------------------------------------
# Пул соединений — общий процесс, но это ОТДЕЛЬНЫЙ пул от db.py слака
# (разные процессы python = разные пулы, это нормально, оба бьют в одну БД)
# ---------------------------------------------------------------------------

_pool: Optional[asyncpg.Pool] = None


async def get_pool() -> asyncpg.Pool:
    global _pool
    if _pool is None:
        ssl_mode = os.getenv("PGSSLMODE")
        _pool = await asyncpg.create_pool(
            host=os.getenv("PGHOST", "localhost"),
            port=int(os.getenv("PGPORT", "5432")),
            database=os.getenv("PGDATABASE", "assistant_db"),
            user=os.getenv("PGUSER"),
            password=os.getenv("PGPASSWORD"),
            ssl=ssl_mode if ssl_mode else None,
            min_size=1,
            max_size=5,
        )
        log.info("Postgres pool (tg) created")
    return _pool


async def close_pool() -> None:
    global _pool
    if _pool is not None:
        await _pool.close()
        _pool = None


def _to_dt(s) -> Optional[datetime]:
    """Принимает ISO-строку или datetime, отдаёт aware datetime либо None."""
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


def _iso(dt) -> Optional[str]:
    if dt is None:
        return None
    return dt.isoformat()


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


# ═══════════════════════════════════════════════════════════════════════════
# STATE: pending / tasks / last_outgoing  →  tg_pending / tg_tasks / tg_last_outgoing
# ═══════════════════════════════════════════════════════════════════════════

async def load_state() -> dict:
    """Замена для синхронного load_state() из state.json — теперь читает БД."""
    pool = await get_pool()
    async with pool.acquire() as conn:
        pending_rows  = await conn.fetch("SELECT * FROM tg_pending")
        task_rows     = await conn.fetch("SELECT * FROM tg_tasks")
        outgoing_rows = await conn.fetch("SELECT chat_id, sent_at FROM tg_last_outgoing")

    state: dict = {"pending": {}, "tasks": {}, "last_outgoing": {}}

    for r in pending_rows:
        state["pending"][r["key"]] = {
            "chat_id":     r["chat_id"],
            "msg_id":      r["msg_id"],
            "name":        r["name"],
            "priority":    r["priority"],
            "reason":      r["reason"],
            "needs_reply": r["needs_reply"],
            "msg_date":    _iso(r["msg_date"]),
            "timestamp":   _iso(r["created_at"]),
        }

    for r in task_rows:
        state["tasks"][r["key"]] = {
            "chat_id":      r["chat_id"],
            "msg_id":       r["msg_id"],
            "chat_name":    r["chat_name"],
            "task_summary": r["task_summary"],
            "priority":     r["priority"],
            "msg_date":     _iso(r["msg_date"]),
            "timestamp":    _iso(r["created_at"]),
        }

    for r in outgoing_rows:
        state["last_outgoing"][r["chat_id"]] = _iso(r["sent_at"])

    return state


async def save_state(state: dict) -> None:
    """Замена для _save_state_sync() — пишет весь dict обратно в БД одной транзакцией."""
    pool = await get_pool()
    async with pool.acquire() as conn:
        async with conn.transaction():
            await conn.execute("DELETE FROM tg_pending")
            if state["pending"]:
                await conn.executemany(
                    """
                    INSERT INTO tg_pending
                        (key, chat_id, msg_id, name, priority, reason, needs_reply, msg_date, created_at)
                    VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)
                    """,
                    [
                        (
                            k,
                            int(v["chat_id"]), int(v["msg_id"]),
                            v.get("name"), float(v.get("priority", 3)),
                            v.get("reason"), bool(v.get("needs_reply", True)),
                            _to_dt(v.get("msg_date")),
                            _to_dt(v.get("timestamp")) or datetime.now(timezone.utc),
                        )
                        for k, v in state["pending"].items()
                    ],
                )

            await conn.execute("DELETE FROM tg_tasks")
            if state["tasks"]:
                await conn.executemany(
                    """
                    INSERT INTO tg_tasks
                        (key, chat_id, msg_id, chat_name, task_summary, priority, msg_date, created_at)
                    VALUES ($1,$2,$3,$4,$5,$6,$7,$8)
                    """,
                    [
                        (
                            k,
                            int(v["chat_id"]), int(v["msg_id"]),
                            v.get("chat_name"), v.get("task_summary"),
                            float(v.get("priority", 3)),
                            _to_dt(v.get("msg_date")),
                            _to_dt(v.get("timestamp")) or datetime.now(timezone.utc),
                        )
                        for k, v in state["tasks"].items()
                    ],
                )

            await conn.execute("DELETE FROM tg_last_outgoing")
            if state["last_outgoing"]:
                await conn.executemany(
                    """
                    INSERT INTO tg_last_outgoing (chat_id, sent_at)
                    VALUES ($1, $2)
                    """,
                    [
                        (str(cid), _to_dt(ts) or datetime.now(timezone.utc))
                        for cid, ts in state["last_outgoing"].items()
                    ],
                )


# ---------------------------------------------------------------------------
# Кэш для load_state_cached() — тот же паттерн что в оригинале, но обновляется
# только через modify_state(), что гарантирует свежесть.
# ---------------------------------------------------------------------------

_state_cache: Optional[dict] = None


def load_state_cached() -> dict:
    """Без изменений по сигнатуре — синхронная, но теперь просто отдаёт
    последний кэш, обновлённый последним await-вызовом modify_state()/init().
    Используется в dashboard_loop/task_reminder_loop/командах — там нет
    необходимости лезть в БД каждый раз, кэш обновляется на каждое изменение."""
    return _state_cache if _state_cache is not None else {"pending": {}, "tasks": {}, "last_outgoing": {}}


_state_write_lock = asyncio.Lock()


async def modify_state(fn) -> None:
    """
    Атомарно: читает текущее состояние из БД, применяет fn (sync или async),
    пишет обратно, обновляет кэш. Сигнатура и поведение как в оригинале —
    просто все шаги теперь await.
    """
    global _state_cache
    async with _state_write_lock:
        state  = await load_state()
        result = fn(state)
        if asyncio.iscoroutine(result):
            await result
        await save_state(state)
        _state_cache = state


# ═══════════════════════════════════════════════════════════════════════════
# Pending / Tasks helpers — ЛОГИКА БЕЗ ИЗМЕНЕНИЙ, просто скопированы как есть
# ═══════════════════════════════════════════════════════════════════════════

MAX_PENDING = int(os.getenv("MAX_PENDING", "500"))
MAX_TASKS   = int(os.getenv("MAX_TASKS", "200"))


def state_add_pending(state: dict, chat_id: int, msg_id: int, name: str,
                       priority: float, reason: str,
                       msg_date=None) -> None:
    key = f"{chat_id}_{msg_id}"
    if key in state["pending"]:
        log.debug("DEDUP SKIP (pending): %s", key)
        return
    if len(state["pending"]) >= MAX_PENDING:
        oldest = min(state["pending"], key=lambda k: state["pending"][k]["timestamp"])
        del state["pending"][oldest]

    real_date = msg_date or datetime.now(timezone.utc)
    if hasattr(real_date, "tzinfo") and real_date.tzinfo is None:
        real_date = real_date.replace(tzinfo=timezone.utc)

    state["pending"][key] = {
        "chat_id":     chat_id,
        "msg_id":      msg_id,
        "name":        name,
        "priority":    priority,
        "reason":      reason,
        "needs_reply": True,
        "msg_date":    real_date.isoformat() if hasattr(real_date, "isoformat") else str(real_date),
        "timestamp":   _now_iso(),
    }
    log.info("NEW PENDING: %s (%.1f)", name, priority)


def state_remove_chat(state: dict, chat_id: int) -> None:
    keys = [k for k, v in state["pending"].items() if v["chat_id"] == chat_id]
    for k in keys:
        del state["pending"][k]
    if keys:
        log.info("STATE CLEANED (replied): чат %d, удалено %d", chat_id, len(keys))


def state_add_task(state: dict, chat_id: int, msg_id: int, chat_name: str,
                    task_summary: str, priority: float,
                    msg_date=None) -> bool:
    key = f"{chat_id}_{msg_id}"
    if key in state["tasks"]:
        log.debug("DEDUP SKIP (task): %s", key)
        return False
    if len(state["tasks"]) >= MAX_TASKS:
        oldest = min(state["tasks"], key=lambda k: state["tasks"][k]["timestamp"])
        del state["tasks"][oldest]

    real_date = msg_date or datetime.now(timezone.utc)
    if hasattr(real_date, "tzinfo") and real_date.tzinfo is None:
        real_date = real_date.replace(tzinfo=timezone.utc)

    state["tasks"][key] = {
        "chat_id":      chat_id,
        "msg_id":       msg_id,
        "chat_name":    chat_name,
        "task_summary": task_summary,
        "priority":     priority,
        "msg_date":     real_date.isoformat() if hasattr(real_date, "isoformat") else str(real_date),
        "timestamp":    _now_iso(),
    }
    log.info("NEW TASK: %s | %s", chat_name, task_summary[:60])
    return True


def state_remove_task_by_key(state: dict, task_key: str) -> Optional[str]:
    entry = state["tasks"].pop(task_key, None)
    return entry.get("task_summary", "") if entry else None


def state_remove_task_by_index(state: dict, index: int):
    tasks_sorted = sorted(
        state["tasks"].items(),
        key=lambda kv: kv[1].get("timestamp", ""),
        reverse=True,
    )
    if index < 1 or index > len(tasks_sorted):
        return None, None
    key, entry = tasks_sorted[index - 1]
    del state["tasks"][key]
    return key, entry["task_summary"]


def state_get_task(state: dict, task_key: str) -> Optional[dict]:
    return state["tasks"].get(task_key)


# ═══════════════════════════════════════════════════════════════════════════
# processed_msgs → tg_processed_msgs
# ═══════════════════════════════════════════════════════════════════════════

async def load_processed_msgs(processed_msgs_set) -> None:
    """Замена для load_processed_msgs() — грузит ключи из БД в SafeBoundedSet."""
    pool = await get_pool()
    async with pool.acquire() as conn:
        rows = await conn.fetch("SELECT key FROM tg_processed_msgs ORDER BY key")
    items = [r["key"] for r in rows]
    processed_msgs_set.load_from_list(items)
    log.info("📂 Загружено %d processed msgs (DB)", len(items))


async def flush_processed_msgs(processed_msgs_set) -> None:
    """Замена для flush_processed_msgs() — пишет текущий снимок SafeBoundedSet в БД.
    Делаем полную пересинхронизацию (DELETE+INSERT), как и раньше при
    перезаписи всего processed_msgs.json целиком."""
    pool = await get_pool()
    items = processed_msgs_set.to_list()
    async with pool.acquire() as conn:
        async with conn.transaction():
            await conn.execute("DELETE FROM tg_processed_msgs")
            if items:
                await conn.executemany(
                    "INSERT INTO tg_processed_msgs (key) VALUES ($1)",
                    [(k,) for k in items],
                )
    log.debug("Flushed %d processed msgs to DB", len(items))


# ═══════════════════════════════════════════════════════════════════════════
# task_notifications → tg_task_notifications + tg_batch_notifications + tg_reminders_sent
# ═══════════════════════════════════════════════════════════════════════════

async def load_task_notifications(task_notifications: dict,
                                   batch_notifications: dict,
                                   sent_reminders: set) -> None:
    """Замена для load_task_notifications() — заполняет переданные dict/set из БД."""
    pool = await get_pool()
    async with pool.acquire() as conn:
        single_rows = await conn.fetch(
            "SELECT notification_msg_id, task_key FROM tg_task_notifications WHERE NOT is_batch"
        )
        batch_rows  = await conn.fetch(
            "SELECT notification_msg_id, task_key FROM tg_batch_notifications ORDER BY notification_msg_id, position"
        )
        remind_rows = await conn.fetch("SELECT task_key FROM tg_reminders_sent")

    for r in single_rows:
        if r["task_key"]:
            task_notifications[r["notification_msg_id"]] = r["task_key"]

    for r in batch_rows:
        mid = r["notification_msg_id"]
        batch_notifications.setdefault(mid, []).append(r["task_key"])

    for r in remind_rows:
        sent_reminders.add(r["task_key"])

    log.info("📂 Загружено %d single + %d batch notifications + %d reminders (DB)",
              len(task_notifications), len(batch_notifications), len(sent_reminders))


async def save_task_notifications(task_notifications: dict,
                                   batch_notifications: dict,
                                   sent_reminders: set) -> None:
    """Замена для _save_task_notifications_sync() — полная пересинхронизация в БД."""
    pool = await get_pool()
    async with pool.acquire() as conn:
        async with conn.transaction():
            await conn.execute("DELETE FROM tg_task_notifications")
            await conn.execute("DELETE FROM tg_batch_notifications")
            await conn.execute("DELETE FROM tg_reminders_sent")

            if task_notifications:
                await conn.executemany(
                    """
                    INSERT INTO tg_task_notifications (notification_msg_id, task_key, is_batch)
                    VALUES ($1, $2, FALSE)
                    """,
                    [(mid, tk) for mid, tk in task_notifications.items()],
                )

            if batch_notifications:
                rows = []
                for mid, keys in batch_notifications.items():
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

            if sent_reminders:
                await conn.executemany(
                    "INSERT INTO tg_reminders_sent (task_key) VALUES ($1)",
                    [(tk,) for tk in sent_reminders],
                )


# ═══════════════════════════════════════════════════════════════════════════
# DASHBOARD ACTIONS: tg_dashboard_actions
#
# Очередь команд "закрыть задачу" / "убрать pending", которые backend
# дашборда (main.py) кладёт в БД через enqueue_close_task() /
# enqueue_remove_pending(), а бот сам разбирает в своём собственном цикле
# dashboard_commands_loop (см. userbot.py) через
# fetch_pending_dashboard_actions() / mark_dashboard_action_done().
#
# Принцип не нарушается: только бот пишет в tg_tasks/tg_pending напрямую.
# Backend дашборда никогда не делает UPDATE/DELETE по этим двум таблицам —
# только кладёт "запрос" сюда. Это нужно, потому что save_state() бота
# полностью перезатирает tg_tasks/tg_pending при каждом сохранении
# (DELETE+INSERT по своему state.json) — прямой DELETE из backend был бы
# откатан на следующем сохранении бота.
# ═══════════════════════════════════════════════════════════════════════════

async def enqueue_close_task(task_key: str) -> Optional[int]:
    """
    Вызывается backend'ом дашборда (main.py), НЕ ботом.

    Кладёт команду "закрыть task_key" в очередь. Защита от дублей: если
    на этот task_key уже есть необработанная (status='pending') команда
    close_task — не создаёт вторую, просто возвращает id существующей.
    Это не блокирует повторное закрытие задачи в будущем (после того как
    предыдущая команда станет 'done') — на случай, если задача почему-то
    переоткроется и её снова нужно закрыть.

    Возвращает id строки в tg_dashboard_actions.
    """
    pool = await get_pool()
    async with pool.acquire() as conn:
        existing = await conn.fetchval(
            """
            SELECT id FROM tg_dashboard_actions
            WHERE task_key = $1 AND action = 'close_task' AND status = 'pending'
            """,
            task_key,
        )
        if existing:
            return existing

        return await conn.fetchval(
            """
            INSERT INTO tg_dashboard_actions (action, task_key, status)
            VALUES ('close_task', $1, 'pending')
            RETURNING id
            """,
            task_key,
        )


async def enqueue_remove_pending(pending_key: str) -> Optional[int]:
    """
    Вызывается backend'ом дашборда (main.py), НЕ ботом.
    Полный аналог enqueue_close_task(), но для action='remove_pending'.
    Тот же столбец task_key переиспользуется для хранения pending_key —
    отдельной колонки не заводится, т.к. колонка action однозначно
    говорит, какой это тип команды.
    """
    pool = await get_pool()
    async with pool.acquire() as conn:
        existing = await conn.fetchval(
            """
            SELECT id FROM tg_dashboard_actions
            WHERE task_key = $1 AND action = 'remove_pending' AND status = 'pending'
            """,
            pending_key,
        )
        if existing:
            return existing

        return await conn.fetchval(
            """
            INSERT INTO tg_dashboard_actions (action, task_key, status)
            VALUES ('remove_pending', $1, 'pending')
            RETURNING id
            """,
            pending_key,
        )


async def fetch_pending_dashboard_actions() -> list[dict]:
    """
    Вызывается ботом (userbot.py) в dashboard_commands_loop.
    Берёт все необработанные команды, в порядке создания (старые первыми).
    """
    pool = await get_pool()
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            """
            SELECT id, action, task_key, created_at
            FROM tg_dashboard_actions
            WHERE status = 'pending'
            ORDER BY created_at
            """
        )
    return [dict(r) for r in rows]


async def mark_dashboard_action_done(action_id: int) -> None:
    """Вызывается ботом после успешного применения команды."""
    pool = await get_pool()
    async with pool.acquire() as conn:
        await conn.execute(
            """
            UPDATE tg_dashboard_actions
            SET status = 'done', processed_at = now()
            WHERE id = $1
            """,
            action_id,
        )


async def mark_dashboard_action_failed(action_id: int, error: str) -> None:
    """
    Вызывается ботом, если применение команды не удалось (например,
    task_key уже не существует — был закрыт другим путём раньше).
    Не ретраится автоматически: команда помечается 'failed' и больше не
    подбирается в fetch_pending_dashboard_actions().
    """
    pool = await get_pool()
    async with pool.acquire() as conn:
        await conn.execute(
            """
            UPDATE tg_dashboard_actions
            SET status = 'failed', processed_at = now(), error = $2
            WHERE id = $1
            """,
            action_id, error[:500],
        )


# ═══════════════════════════════════════════════════════════════════════════
# ARCHIVE: tg_tasks_archive / tg_pending_archive
#
# Append-only журнал того, что было закрыто/убрано и когда. В отличие от
# tg_tasks/tg_pending, эти таблицы НИКОГДА не перезатираются save_state() —
# бот только дописывает сюда строку в момент закрытия, через
# ON CONFLICT DO NOTHING (на случай гонки двух путей закрытия одной и той
# же записи — например, "done" в чате и dashboard почти одновременно).
#
# Требует миграции (создание таблиц tg_tasks_archive / tg_pending_archive)
# перед использованием — см. schema_tg_archive.sql.
# ═══════════════════════════════════════════════════════════════════════════

async def archive_task(key: str, entry: dict, closed_via: str) -> None:
    """
    Вызывается ботом сразу после успешного state_remove_task_by_key(),
    из ЛЮБОГО пути закрытия (dashboard / reply "done" / /taskdone).
    entry — снимок dict, что лежал в state["tasks"][key] ДО удаления.
    closed_via — короткая метка источника: 'dashboard' / 'telegram_reply' /
    'telegram_reply_batch' / 'taskdone_cmd'.
    """
    pool = await get_pool()
    async with pool.acquire() as conn:
        await conn.execute(
            """
            INSERT INTO tg_tasks_archive
                (key, chat_id, msg_id, chat_name, task_summary, priority,
                 msg_date, created_at, closed_via)
            VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)
            ON CONFLICT (key) DO NOTHING
            """,
            key,
            int(entry["chat_id"]), int(entry["msg_id"]),
            entry.get("chat_name"), entry.get("task_summary"),
            float(entry.get("priority", 3)),
            _to_dt(entry.get("msg_date")),
            _to_dt(entry.get("timestamp")),
            closed_via,
        )


async def archive_pending(key: str, entry: dict, removed_via: str) -> None:
    """
    Аналог archive_task(), но для pending. entry — снимок dict, что лежал
    в state["pending"][key] ДО удаления. removed_via — 'dashboard' /
    'replied_in_chat'.
    """
    pool = await get_pool()
    async with pool.acquire() as conn:
        await conn.execute(
            """
            INSERT INTO tg_pending_archive
                (key, chat_id, msg_id, name, priority, reason,
                 msg_date, created_at, removed_via)
            VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)
            ON CONFLICT (key) DO NOTHING
            """,
            key,
            int(entry["chat_id"]), int(entry["msg_id"]),
            entry.get("name"), float(entry.get("priority", 3)),
            entry.get("reason"),
            _to_dt(entry.get("msg_date")),
            _to_dt(entry.get("timestamp")),
            removed_via,
        )


async def get_archived_tasks(limit: int = 200) -> list[dict]:
    """Вызывается backend'ом дашборда (main.py) для эндпоинта /api/archive."""
    pool = await get_pool()
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            "SELECT * FROM tg_tasks_archive ORDER BY closed_at DESC LIMIT $1",
            limit,
        )
    return [dict(r) for r in rows]


async def get_archived_pending(limit: int = 200) -> list[dict]:
    """Вызывается backend'ом дашборда (main.py) для эндпоинта /api/archive."""
    pool = await get_pool()
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            "SELECT * FROM tg_pending_archive ORDER BY removed_at DESC LIMIT $1",
            limit,
        )
    return [dict(r) for r in rows]