"""
state.py — управление персистентным состоянием агента.

Хранит только то, что нужно агенту: задачи, треды, саммари каналов.
НЕ хранит копию Slack — Slack уже хранит историю.
"""

import difflib
import json
import os
import re
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Literal

STATE_FILE = "state.json"

TaskStatus = Literal["open", "probably_done", "closed"]
EntityType = Literal["task", "question", "decision", "risk", "reminder"]


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _new_id(prefix: str) -> str:
    return f"{prefix}_{uuid.uuid4().hex[:8]}"


def _sanitize_source_text(text: str) -> str:
    """Маскирует очевидные секреты перед сохранением в state.json."""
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


def load() -> dict:
    path = Path(STATE_FILE)
    if not path.exists():
        return _empty_state()
    with open(path) as f:
        content = f.read().strip()
        if not content:
            return _empty_state()
        return json.loads(content)


def save(state: dict) -> None:
    """Атомарная запись: пишем во временный файл и атомарно переименовываем,
    чтобы убить процесс посреди записи не оставлял state.json в битом виде."""
    tmp_path = f"{STATE_FILE}.tmp"
    with open(tmp_path, "w") as f:
        json.dump(state, f, ensure_ascii=False, indent=2)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp_path, STATE_FILE)


def _empty_state() -> dict:
    return {
        "meta": {
            "version": "1.0",
            "created_at": _now(),
            "last_poll": None,
            # cursor для команд — выживает при рестарте
            "commands_cursor": None,
        },
        # Последний прочитанный timestamp по каждому каналу
        # { channel_id: "1234567890.123456" }
        "cursors": {},

        # Память по тредам
        # { "channel_id:thread_ts": ThreadMemory }
        "threads": {},

        # Все сущности (задачи, вопросы, решения, риски, напоминания)
        # { entity_id: Entity }
        "entities": {},

        # Краткая память каналов (обновляется редко)
        # { channel_id: ChannelSummary }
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
# Commands cursor — персистируется между рестартами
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
    """Создать или обновить память треда."""
    key = f"{channel_id}:{thread_ts}"
    thread = state["threads"].get(key, {
        "id": key,
        "channel_id": channel_id,
        "thread_ts": thread_ts,
        "status": "active",   # active | resolved | stale
        "summary": None,
        "entity_ids": [],     # ссылки на entities
        "message_count": 0,
        "my_reply_count": 0,  # сколько раз я сам отвечал в этом треде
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
# Entities (tasks / questions / decisions / risks / reminders)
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
    Ищет уже открытую (open/probably_done) сущность того же типа,
    в том же канале/треде, похожую по заголовку — чтобы не плодить дубликаты
    одной и той же задачи из нескольких сообщений ("проверь деплой",
    "напоминаю про деплой", ...).

    Сравнение комбинирует два сигнала:
    - посимвольное сходство (difflib) — ловит близкие/опечатанные формулировки;
    - пересечение значимых слов — ловит перефразирование с общим "ядром"
      (другой порядок слов, добавленные "напоминаю"/"пожалуйста" и т.п.).

    Ограничение: это чисто лексическое сравнение, без морфологии/эмбеддингов.
    Полностью разные формулировки одной и той же проблемы без общих слов
    ("ну что там с деплоем?" vs "проверь прод") дедуп не поймает — для этого
    нужна семантическая близость (эмбеддинги) или сверка через LLM.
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
    extracted_by: str = "heuristic",  # "heuristic" | "llm"
) -> dict:
    eid = _new_id(entity_type[:3])
    entity = {
        "id": eid,
        "type": entity_type,
        "title": title,
        "status": "open",          # open | probably_done | closed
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
        # ts Slack-сообщения с уведомлением — на него проверяется реакция ✅
        "notify_ts": None,
    }
    state["entities"][eid] = entity

    # Привязываем к треду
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
    """
    Задачи которые не закрыты и не обновлялись больше N часов.
    Учитывает updated_at и активность треда.
    """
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

        # Проверяем активность треда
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
# Channel memory (обновляется редко)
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
# Dashboard ts — выживает при рестарте, бот редактирует старое сообщение
# ---------------------------------------------------------------------------

def get_dashboard_ts(state: dict) -> str | None:
    return state["meta"].get("dashboard_ts")


def set_dashboard_ts(state: dict, ts: str | None) -> None:
    state["meta"]["dashboard_ts"] = ts


# ---------------------------------------------------------------------------
# notify_ts — ts уведомления по каждой сущности, для проверки реакции ✅
# ---------------------------------------------------------------------------

def set_notify_ts(state: dict, entity_id: str, ts: str | None) -> None:
    if entity_id in state["entities"]:
        state["entities"][entity_id]["notify_ts"] = ts