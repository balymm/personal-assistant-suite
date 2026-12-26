"""
db.py — управление персистентным состоянием агента, на Postgres (asyncpg).

Drop-in замена для state.py: тот же публичный API (load/save/get_open_entities/
add_entity/find_similar_open_entity/...), та же семантика аргументов.
В slack_assistant.py достаточно поменять "import state as st" на "import db as st" —
остальной код не трогаем.

ВАЖНО — отличие от state.py по модели использования:
state.py работал с state: dict, который ты явно load() в начале и save() в конце.
db.py работает так же на уровне API (везде принимает/возвращает dict "app_state"),
но под капотом app_state — это просто закэшированный в памяти снимок БД:
    - load() читает всё из Postgres в dict (как раньше из state.json)
    - save() пишет этот dict обратно в Postgres одной транзакцией
Между load() и save() весь код в slack_assistant.py продолжает мутировать
app_state как обычный dict в памяти — ничего в остальном коде менять не нужно.

Требует: pip install asyncpg --break-system-packages
Подключение через переменные окружения (PGHOST/PGPORT/PGDATABASE/PGUSER/PGPASSWORD).
PGSCHEMA опционально задает PostgreSQL schema с отдельным набором таблиц для конкретного пользователя.
"""

import difflib
import logging
import os
import re
import uuid
from datetime import datetime, timezone
from typing import Literal

import asyncpg

logger = logging.getLogger(__name__)

TaskStatus = Literal["open", "probably_done", "closed"]
EntityType = Literal["task", "question", "decision", "risk", "reminder"]

# ---------------------------------------------------------------------------
# Пул соединений — создаётся лениво, один на процесс
# ---------------------------------------------------------------------------

_pool: asyncpg.Pool | None = None


def _get_schema_name() -> str:
    schema = os.getenv("PGSCHEMA", "public").strip() or "public"
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", schema):
        raise ValueError(
            "PGSCHEMA must be a valid PostgreSQL identifier: letters, digits and underscores only"
        )
    return schema


async def _get_pool() -> asyncpg.Pool:
    global _pool
    if _pool is None:
        schema = _get_schema_name()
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
            server_settings={"search_path": schema},
        )
        logger.info(f"Postgres connection pool created (schema={schema})")
    return _pool


async def close_pool() -> None:
    """Вызвать при graceful shutdown, если нужно явно закрыть пул."""
    global _pool
    if _pool is not None:
        await _pool.close()
        _pool = None


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _new_id(prefix: str) -> str:
    return f"{prefix}_{uuid.uuid4().hex[:8]}"


def _sanitize_source_text(text: str) -> str:
    """Маскирует очевидные секреты перед сохранением — без изменений из state.py."""
    patterns = [
        (r"xox[baprs]-[A-Za-z0-9-]+", "[SLACK_TOKEN]"),
        (r"sk-[A-Za-z0-9_-]{20,}", "[API_KEY]"),
        (r"(?i)(password|passwd|pwd|token|api[_-]?key|secret)\s*[:=]\s*\S+", r"\1=[REDACTED]"),
        (r"(?i)authorization:\s*bearer\s+\S+", "authorization: bearer [REDACTED]"),
    ]
    result = text
    for pattern, replacement in patterns:
        result = re.sub(pattern, replacement, result)
    return result


# ---------------------------------------------------------------------------
# Конвертация между БД-строками (asyncpg.Record) и dict-структурой state.json
# ---------------------------------------------------------------------------

def _iso(dt) -> str | None:
    """asyncpg возвращает TIMESTAMPTZ как datetime — приводим к isoformat-строке,
    чтобы остальной код (который ждёт строки, как раньше из json) не изменился."""
    if dt is None:
        return None
    return dt.isoformat()


def _entity_row_to_dict(row: asyncpg.Record) -> dict:
    return {
        "id": row["id"],
        "type": row["type"],
        "title": row["title"],
        "status": row["status"],
        "channel_id": row["channel_id"],
        "thread_ts": row["thread_ts"],
        "source_ts": row["source_ts"],
        "source_text": row["source_text"],
        "requester_id": row["requester_id"],
        "due_text": row["due_text"],
        "extracted_by": row["extracted_by"],
        "created_at": _iso(row["created_at"]),
        "updated_at": _iso(row["updated_at"]),
        "reminded_at": _iso(row["reminded_at"]),
        "reminder_count": row["reminder_count"],
        "closed_at": _iso(row["closed_at"]),
        "close_reason": row["close_reason"],
        "notify_ts": row["notify_ts"],
    }


def _thread_row_to_dict(row: asyncpg.Record) -> dict:
    return {
        "id": row["id"],
        "channel_id": row["channel_id"],
        "thread_ts": row["thread_ts"],
        "status": row["status"],
        "summary": row["summary"],
        "entity_ids": [],  # заполняется после, на основе entities.thread_ts (см. load())
        "message_count": row["message_count"],
        "my_reply_count": row["my_reply_count"],
        "created_at": _iso(row["created_at"]),
        "last_activity": _iso(row["last_activity"]),
    }


def _channel_row_to_dict(row: asyncpg.Record) -> dict:
    return {
        "id": row["id"],
        "name": row["name"],
        "summary": row["summary"],
        "summary_updated_at": _iso(row["summary_updated_at"]),
        "messages_since_summary": row["messages_since_summary"],
    }


def _parse_iso(s: str | None):
    if not s:
        return None
    return datetime.fromisoformat(s)


# ---------------------------------------------------------------------------
# load / save — читают/пишут весь снимок состояния, как state.py
# ---------------------------------------------------------------------------

async def load() -> dict:
    pool = await _get_pool()
    async with pool.acquire() as conn:
        meta_row = await conn.fetchrow("SELECT * FROM meta WHERE id = 1")
        cursor_rows = await conn.fetch("SELECT channel_id, ts FROM cursors")
        thread_rows = await conn.fetch("SELECT * FROM threads")
        entity_rows = await conn.fetch("SELECT * FROM entities")
        channel_rows = await conn.fetch("SELECT * FROM channels")

    state = {
        "meta": {
            "version": meta_row["version"] if meta_row else "1.0",
            "created_at": _iso(meta_row["created_at"]) if meta_row else _now(),
            "last_poll": _iso(meta_row["last_poll"]) if meta_row else None,
            "commands_cursor": meta_row["commands_cursor"] if meta_row else None,
            "dashboard_ts": meta_row["dashboard_ts"] if meta_row else None,
        },
        "cursors": {r["channel_id"]: r["ts"] for r in cursor_rows},
        "threads": {},
        "entities": {},
        "channels": {r["id"]: _channel_row_to_dict(r) for r in channel_rows},
    }

    for r in entity_rows:
        state["entities"][r["id"]] = _entity_row_to_dict(r)

    for r in thread_rows:
        state["threads"][r["id"]] = _thread_row_to_dict(r)

    # entity_ids у тредов в state.json — явный список. В БД эта связь выводится
    # из entities.thread_ts/channel_id, поэтому восстанавливаем её здесь, чтобы
    # get_thread_entities() работал точно так же, как раньше.
    for eid, e in state["entities"].items():
        if e["thread_ts"]:
            key = f"{e['channel_id']}:{e['thread_ts']}"
            if key in state["threads"]:
                state["threads"][key]["entity_ids"].append(eid)

    return state


async def save(state: dict) -> None:
    """
    Пишет весь dict обратно в Postgres одной транзакцией (аналог атомарной
    записи tmp+rename в state.py, но на уровне БД — транзакция либо
    применяется целиком, либо откатывается целиком при ошибке).
    """
    pool = await _get_pool()
    async with pool.acquire() as conn:
        async with conn.transaction():
            meta = state["meta"]
            await conn.execute(
                """
                INSERT INTO meta (id, version, created_at, last_poll, commands_cursor, dashboard_ts)
                VALUES (1, $1, $2, $3, $4, $5)
                ON CONFLICT (id) DO UPDATE SET
                    version = EXCLUDED.version,
                    last_poll = EXCLUDED.last_poll,
                    commands_cursor = EXCLUDED.commands_cursor,
                    dashboard_ts = EXCLUDED.dashboard_ts
                """,
                meta.get("version", "1.0"),
                _parse_iso(meta.get("created_at")) or datetime.now(timezone.utc),
                _parse_iso(meta.get("last_poll")),
                meta.get("commands_cursor"),
                meta.get("dashboard_ts"),
            )

            if state["cursors"]:
                await conn.executemany(
                    """
                    INSERT INTO cursors (channel_id, ts) VALUES ($1, $2)
                    ON CONFLICT (channel_id) DO UPDATE SET ts = EXCLUDED.ts
                    """,
                    [(cid, ts) for cid, ts in state["cursors"].items()],
                )

            if state["channels"]:
                await conn.executemany(
                    """
                    INSERT INTO channels (id, name, summary, summary_updated_at, messages_since_summary)
                    VALUES ($1, $2, $3, $4, $5)
                    ON CONFLICT (id) DO UPDATE SET
                        name = EXCLUDED.name,
                        summary = EXCLUDED.summary,
                        summary_updated_at = EXCLUDED.summary_updated_at,
                        messages_since_summary = EXCLUDED.messages_since_summary
                    """,
                    [
                        (
                            ch["id"], ch.get("name"), ch.get("summary"),
                            _parse_iso(ch.get("summary_updated_at")),
                            ch.get("messages_since_summary", 0),
                        )
                        for ch in state["channels"].values()
                    ],
                )

            if state["threads"]:
                await conn.executemany(
                    """
                    INSERT INTO threads (
                        id, channel_id, thread_ts, status, summary,
                        message_count, my_reply_count, created_at, last_activity
                    )
                    VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
                    ON CONFLICT (id) DO UPDATE SET
                        status = EXCLUDED.status,
                        summary = EXCLUDED.summary,
                        message_count = EXCLUDED.message_count,
                        my_reply_count = EXCLUDED.my_reply_count,
                        last_activity = EXCLUDED.last_activity
                    """,
                    [
                        (
                            t["id"], t["channel_id"], t["thread_ts"], t.get("status", "active"),
                            t.get("summary"), t.get("message_count", 0), t.get("my_reply_count", 0),
                            _parse_iso(t.get("created_at")) or datetime.now(timezone.utc),
                            _parse_iso(t.get("last_activity")) or datetime.now(timezone.utc),
                        )
                        for t in state["threads"].values()
                    ],
                )

            if state["entities"]:
                await conn.executemany(
                    """
                    INSERT INTO entities (
                        id, type, title, status, channel_id, thread_ts, source_ts,
                        source_text, requester_id, due_text, extracted_by,
                        created_at, updated_at, reminded_at, reminder_count,
                        closed_at, close_reason, notify_ts
                    )
                    VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18)
                    ON CONFLICT (id) DO UPDATE SET
                        status = EXCLUDED.status,
                        due_text = EXCLUDED.due_text,
                        updated_at = EXCLUDED.updated_at,
                        reminded_at = EXCLUDED.reminded_at,
                        reminder_count = EXCLUDED.reminder_count,
                        closed_at = EXCLUDED.closed_at,
                        close_reason = EXCLUDED.close_reason,
                        notify_ts = EXCLUDED.notify_ts
                    """,
                    [
                        (
                            e["id"], e["type"], e["title"], e.get("status", "open"),
                            e["channel_id"], e.get("thread_ts"), e.get("source_ts"),
                            e.get("source_text"), e.get("requester_id"), e.get("due_text"),
                            e.get("extracted_by", "heuristic"),
                            _parse_iso(e.get("created_at")) or datetime.now(timezone.utc),
                            _parse_iso(e.get("updated_at")) or datetime.now(timezone.utc),
                            _parse_iso(e.get("reminded_at")), e.get("reminder_count", 0),
                            _parse_iso(e.get("closed_at")), e.get("close_reason"),
                            e.get("notify_ts"),
                        )
                        for e in state["entities"].values()
                    ],
                )


def _empty_state() -> dict:
    """Оставлено для совместимости — load() из пустой БД даёт эквивалентный dict."""
    return {
        "meta": {
            "version": "1.0",
            "created_at": _now(),
            "last_poll": None,
            "commands_cursor": None,
        },
        "cursors": {},
        "threads": {},
        "entities": {},
        "channels": {},
    }


# ---------------------------------------------------------------------------
# Cursors
# ---------------------------------------------------------------------------

def get_cursor(state: dict, channel_id: str) -> str | None:
    return state["cursors"].get(channel_id)


def set_cursor(state: dict, channel_id: str, ts: str) -> None:
    state["cursors"][channel_id] = ts


# ---------------------------------------------------------------------------
# Commands cursor
# ---------------------------------------------------------------------------

def get_commands_cursor(state: dict) -> str | None:
    return state["meta"].get("commands_cursor")


def set_commands_cursor(state: dict, ts: str) -> None:
    state["meta"]["commands_cursor"] = ts


# ---------------------------------------------------------------------------
# Thread Memory
# ---------------------------------------------------------------------------

def get_thread(state: dict, channel_id: str, thread_ts: str) -> dict | None:
    key = f"{channel_id}:{thread_ts}"
    return state["threads"].get(key)


def upsert_thread(state: dict, channel_id: str, thread_ts: str, **kwargs) -> dict:
    key = f"{channel_id}:{thread_ts}"
    thread = state["threads"].get(key, {
        "id": key,
        "channel_id": channel_id,
        "thread_ts": thread_ts,
        "status": "active",
        "summary": None,
        "entity_ids": [],
        "message_count": 0,
        "my_reply_count": 0,
        "created_at": _now(),
        "last_activity": _now(),
    })
    thread.update(kwargs)
    thread["last_activity"] = _now()
    state["threads"][key] = thread
    return thread


def get_thread_entities(state: dict, thread_key: str) -> list[dict]:
    thread = state["threads"].get(thread_key, {})
    ids = thread.get("entity_ids", [])
    return [state["entities"][eid] for eid in ids if eid in state["entities"]]


# ---------------------------------------------------------------------------
# Entities — дедуп, добавление, закрытие — логика идентична state.py
# ---------------------------------------------------------------------------

_STOPWORDS_RU = {
    "и", "в", "на", "с", "к", "по", "за", "из", "от", "до", "у", "о",
    "не", "ли", "же", "то", "что", "как", "это", "уже", "ну", "там",
    "тут", "про", "для", "при", "а", "но", "или", "the", "a", "to",
    "of", "in", "on", "for", "and", "is", "it",
}


def _content_words(text: str) -> set[str]:
    words = re.findall(r"[a-zA-Zа-яА-ЯёЁ0-9]+", text.lower())
    return {w for w in words if w not in _STOPWORDS_RU and len(w) > 2}


def find_similar_open_entity(
    state: dict,
    entity_type: EntityType,
    title: str,
    channel_id: str,
    thread_ts: str | None,
    threshold: float = 0.82,
) -> dict | None:
    """
    Лексическое сравнение в памяти — без изменений из state.py.
    (Альтернативой было бы перенести это в SQL через pg_trgm similarity(),
    но это даст другие числа схожести и потребует расширения pg_trgm —
    оставляю в Python, чтобы поведение дедупа не изменилось.)
    """
    title_norm = title.strip().lower()
    if not title_norm:
        return None
    title_words = _content_words(title)

    best_match, best_score = None, 0.0
    for e in state["entities"].values():
        if e["status"] == "closed" or e["type"] != entity_type or e["channel_id"] != channel_id:
            continue
        if thread_ts and e.get("thread_ts") != thread_ts:
            continue

        other_title = e["title"].strip()
        ratio = difflib.SequenceMatcher(None, title_norm, other_title.lower()).ratio()

        other_words = _content_words(other_title)
        shared = title_words & other_words
        jaccard = len(shared) / len(title_words | other_words) if (title_words and other_words) else 0.0

        is_match = ratio >= threshold or (jaccard >= 0.5 and len(shared) >= 1)
        score = max(ratio, jaccard)
        if is_match and score > best_score:
            best_score = score
            best_match = e
    return best_match


def add_entity(
    state: dict,
    entity_type: EntityType,
    title: str,
    channel_id: str,
    thread_ts: str | None,
    message_ts: str,
    message_text: str,
    requester_id: str | None = None,
    due_text: str | None = None,
    extracted_by: str = "heuristic",
) -> dict:
    eid = _new_id(entity_type[:3])
    entity = {
        "id": eid,
        "type": entity_type,
        "title": title,
        "status": "open",
        "channel_id": channel_id,
        "thread_ts": thread_ts,
        "source_ts": message_ts,
        "source_text": _sanitize_source_text(message_text[:500]),
        "requester_id": requester_id,
        "due_text": due_text,
        "extracted_by": extracted_by,
        "created_at": _now(),
        "updated_at": _now(),
        "reminded_at": None,
        "reminder_count": 0,
        "closed_at": None,
        "close_reason": None,
        "notify_ts": None,
    }
    state["entities"][eid] = entity

    if thread_ts:
        thread_key = f"{channel_id}:{thread_ts}"
        if thread_key in state["threads"]:
            if eid not in state["threads"][thread_key]["entity_ids"]:
                state["threads"][thread_key]["entity_ids"].append(eid)

    return entity


def close_entity(state: dict, entity_id: str, reason: str = "manual") -> None:
    if entity_id in state["entities"]:
        state["entities"][entity_id]["status"] = "closed"
        state["entities"][entity_id]["closed_at"] = _now()
        state["entities"][entity_id]["close_reason"] = reason
        state["entities"][entity_id]["updated_at"] = _now()


def mark_probably_done(state: dict, entity_id: str) -> None:
    if entity_id in state["entities"]:
        state["entities"][entity_id]["status"] = "probably_done"
        state["entities"][entity_id]["updated_at"] = _now()


def get_open_entities(state: dict, entity_type: EntityType | None = None) -> list[dict]:
    result = []
    for e in state["entities"].values():
        if e["status"] in ("open", "probably_done"):
            if entity_type is None or e["type"] == entity_type:
                result.append(e)
    return sorted(result, key=lambda x: x["created_at"], reverse=True)


def get_stale_entities(state: dict, hours: int = 48) -> list[dict]:
    from datetime import timedelta
    threshold = datetime.now(timezone.utc) - timedelta(hours=hours)
    result = []
    for e in state["entities"].values():
        if e["status"] != "open":
            continue
        if e["type"] not in ("task", "reminder"):
            continue

        anchor_str = e.get("updated_at") or e.get("created_at")
        try:
            anchor = datetime.fromisoformat(anchor_str)
        except (ValueError, TypeError):
            continue

        if anchor >= threshold:
            continue

        thread_ts = e.get("thread_ts")
        channel_id = e.get("channel_id")
        if thread_ts and channel_id:
            thread_key = f"{channel_id}:{thread_ts}"
            thread = state["threads"].get(thread_key)
            if thread:
                try:
                    last_activity = datetime.fromisoformat(thread["last_activity"])
                    if last_activity >= threshold:
                        continue
                except (ValueError, TypeError, KeyError):
                    pass

        result.append(e)
    return result


# ---------------------------------------------------------------------------
# Channel memory
# ---------------------------------------------------------------------------

def upsert_channel(state: dict, channel_id: str, **kwargs) -> dict:
    ch = state["channels"].get(channel_id, {
        "id": channel_id,
        "name": None,
        "summary": None,
        "summary_updated_at": None,
        "messages_since_summary": 0,
    })
    ch.update(kwargs)
    state["channels"][channel_id] = ch
    return ch


def increment_channel_messages(state: dict, channel_id: str, count: int = 1) -> None:
    if channel_id in state["channels"]:
        state["channels"][channel_id]["messages_since_summary"] += count


# ---------------------------------------------------------------------------
# Dashboard ts
# ---------------------------------------------------------------------------

def get_dashboard_ts(state: dict) -> str | None:
    return state["meta"].get("dashboard_ts")


def set_dashboard_ts(state: dict, ts: str | None) -> None:
    state["meta"]["dashboard_ts"] = ts


# ---------------------------------------------------------------------------
# notify_ts
# ---------------------------------------------------------------------------

def set_notify_ts(state: dict, entity_id: str, ts: str | None) -> None:
    if entity_id in state["entities"]:
        state["entities"][entity_id]["notify_ts"] = ts


# ---------------------------------------------------------------------------
# Slack dashboard actions — очередь команд "закрыть с дашборда"
#
# Архитектурный аналог tg_dashboard_actions у Telegram, но в отдельной
# таблице slack_dashboard_actions (см. docstring в migration_slack_
# dashboard_actions.sql, почему отдельная, а не общая).
#
# ВАЖНО, почему очередь обязательна и здесь, а не прямой UPDATE из
# main.py: save() выше пишет в Postgres именно ту копию app_state, что
# лежит в памяти процесса бота на момент вызова save() — НЕ то, что
# прямо сейчас в БД. Если backend дашборда сделает прямой
# UPDATE entities SET status='closed' между двумя циклами бота, то на
# СВОЁМ следующем save() бот перезапишет статус обратно на 'open',
# потому что в его app_state эта сущность всё ещё открыта — он не знает,
# что сайт её закрыл. Поэтому закрытие идёт через очередь команд,
# которую сам бот читает и применяет к app_state ДО своего save(),
# точно так же, как handle_commands()/check_reactions() выше уже делают
# close_entity() + save() для своих путей закрытия (done/реакция).
#
# Эти функции работают НЕ с app_state (dict в памяти), а напрямую с БД —
# это отдельный канал связи "backend → bot", а не часть снимка
# состояния, поэтому они не принимают/не возвращают state и используют
# свой собственный pool-acquire, как load()/save() выше.
# ---------------------------------------------------------------------------

async def fetch_pending_slack_actions() -> list[dict]:
    """Возвращает необработанные команды (status='pending'), старые сначала —
    чтобы применять их в порядке постановки в очередь."""
    pool = await _get_pool()
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            """
            SELECT id, action, entity_id, created_at
            FROM slack_dashboard_actions
            WHERE status = 'pending'
            ORDER BY created_at ASC
            """
        )
    return [
        {
            "id": r["id"],
            "action": r["action"],
            "entity_id": r["entity_id"],
            "created_at": _iso(r["created_at"]),
        }
        for r in rows
    ]


async def mark_slack_action_done(action_id: int) -> None:
    pool = await _get_pool()
    async with pool.acquire() as conn:
        await conn.execute(
            """
            UPDATE slack_dashboard_actions
            SET status = 'done', processed_at = now()
            WHERE id = $1
            """,
            action_id,
        )


async def mark_slack_action_failed(action_id: int, error: str) -> None:
    pool = await _get_pool()
    async with pool.acquire() as conn:
        await conn.execute(
            """
            UPDATE slack_dashboard_actions
            SET status = 'failed', processed_at = now(), error = $2
            WHERE id = $1
            """,
            action_id,
            error[:500],
        )