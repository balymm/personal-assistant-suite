"""
Userbot для Telegram на базе Telethon + AsyncOpenAI.
Production-ready версия с Task Detection и служебным чатом.

ПРИВАТНОСТЬ:
  Сообщения анализируются в памяти и не сохраняются после завершения анализа.
  В state.json, tasks, логах и кэше хранятся только метаданные:
  chat_id, msg_id, chat_name, priority, timestamp, task_summary.
  Текст сообщений и preview нигде на диск не записываются.

Установка:
    pip install telethon openai python-dotenv

Создайте файл .env рядом со скриптом:
    API_ID=12345678
    API_HASH=your_api_hash
    OPENAI_KEY=your_openai_key

Запуск:
    python userbot.py            # обычный запуск
    python userbot.py --dry-run  # без записи state на диск

Команды (пишите в служебный чат):
    /stats              — статистика
    /done <имя>         — снять чат с pending
    /clear              — очистить весь pending
    /scan               — запустить ресканирование
    /tasks              — список задач
    /taskdone <номер>   — удалить задачу из списка

Закрытие задачи:
    Ответьте (reply) на уведомление задачи словом: done / Done / DONE
"""

import asyncio
import hashlib
import json
import logging
import os
import re
import sys
import time
from collections import OrderedDict, deque
from datetime import datetime, timezone
from pathlib import Path

from dotenv import load_dotenv
from telethon import TelegramClient, events
from telethon.errors import (
    FloodWaitError,
    MessageIdInvalidError,
    MessageNotModifiedError,
)
from telethon.tl.types import Channel, User
from openai import AsyncOpenAI

# ═══════════════════════════════════════════════════════════════════════════
# КОНФИГУРАЦИЯ
# ═══════════════════════════════════════════════════════════════════════════

load_dotenv()

API_ID   = int(os.environ["API_ID"])
API_HASH = os.environ["API_HASH"]
SESSION  = os.getenv("SESSION", "my_session")

OPENAI_KEY   = os.environ["OPENAI_KEY"]
OPENAI_MODEL = os.getenv("OPENAI_MODEL", "gpt-4o-mini")

USE_AI               = os.getenv("USE_AI", "false").lower() == "true"
DIALOGS_LIMIT        = int(os.getenv("DIALOGS_LIMIT", "200"))
MAX_AI_CALLS_PER_RUN = int(os.getenv("MAX_AI_CALLS_PER_RUN", "50"))
RESCAN_INTERVAL      = int(os.getenv("RESCAN_INTERVAL", "300"))

SERVICE_CHAT_TITLE   = os.getenv("SERVICE_CHAT_TITLE", "🤖 Work Assistant")

AI_COOLDOWN_INITIAL = 60
AI_COOLDOWN_MIN     = 30
AI_COOLDOWN_MAX     = 300

BURST_LIMIT  = 5
BURST_WINDOW = 60

MAX_PENDING          = 500
MAX_TASKS            = 200
AI_CACHE_MAX_SIZE    = 1000
PROCESSED_MSG_MAX    = 10_000
MAX_BATCH_CONCURRENT = 5
MAX_TOKEN_ESTIMATE   = 500

DASHBOARD_UPDATE_INTERVAL = 8
DASHBOARD_DEBOUNCE_SEC    = 3.0
DASHBOARD_TOP_N           = 10
DASHBOARD_MSG_FILE        = "dashboard_msg_id.txt"

STATE_FILE              = "state.json"
PROCESSED_MSG_FILE      = "processed_msgs.json"
# Формат: { "notification_msg_id": "task_key", ... }
TASK_NOTIFICATIONS_FILE = "task_notifications.json"
DRY_RUN                 = "--dry-run" in sys.argv


# ═══════════════════════════════════════════════════════════════════════════
# ЛОГИРОВАНИЕ
# ═══════════════════════════════════════════════════════════════════════════

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger("userbot")
if os.getenv("LOG_LEVEL", "").upper() == "DEBUG":
    log.setLevel(logging.DEBUG)


# ═══════════════════════════════════════════════════════════════════════════
# КОНСТАНТЫ / КЛИЕНТЫ
# ═══════════════════════════════════════════════════════════════════════════

openai_client = AsyncOpenAI(api_key=OPENAI_KEY)

OPENAI_PROMPT = """Ты ассистент, который анализирует сообщения в Telegram.
Тебе приходит сообщение: "{text}"

Ответь строго в JSON формате:
{{
  "needs_reply": true/false,
  "priority": 1-5,
  "reason": "короткое объяснение",
  "is_task": true/false,
  "task_summary": "краткое описание задачи или пустая строка"
}}

Правила для needs_reply:
- вопрос → true
- просьба → true
- информация без ожидания ответа → false
- сомневаешься → true

Правила для is_task:
- поручение, просьба выполнить работу → true
- просьба подготовить документ, отчёт → true
- просьба проверить, исправить, написать код → true
- фразы: "нужно сделать", "надо", "сделай", "проверь", "исправь", "посмотри", "не забудь" → true
- просто вопрос или информация без поручения → false

Если is_task = true — заполни task_summary кратким описанием (до 80 символов).
Если is_task = false — task_summary = ""."""

FALLBACK = {
    "needs_reply":  True,
    "priority":     3,
    "reason":       "fallback (ошибка API)",
    "is_task":      False,
    "task_summary": "",
}

JUNK_MESSAGES = {
    "ок", "ok", "окк", "спс", "спасибо", "👍", "👌", "🙏",
    "+", "да", "нет", "ладно", "понял", "понятно", "хорошо",
}


# ═══════════════════════════════════════════════════════════════════════════
# ВСПОМОГАТЕЛЬНЫЕ СТРУКТУРЫ
# ═══════════════════════════════════════════════════════════════════════════

class SafeBoundedSet:
    def __init__(self, max_size: int):
        self._max  = max_size
        self._data: dict[str, None] = {}
        self._lock = asyncio.Lock()

    async def contains_or_add(self, item: str) -> bool:
        async with self._lock:
            if item in self._data:
                return True
            if len(self._data) >= self._max:
                del self._data[next(iter(self._data))]
            self._data[item] = None
            return False

    def load_from_list(self, items: list) -> None:
        for item in items[-self._max:]:
            self._data[item] = None

    def to_list(self) -> list:
        return list(self._data.keys())

    def __len__(self) -> int:
        return len(self._data)


class AdaptiveCooldown:
    def __init__(self):
        self._last_call:  dict[int, float] = {}
        self._current_cd: dict[int, float] = {}

    def get(self, chat_id: int) -> float:
        return self._current_cd.get(chat_id, AI_COOLDOWN_INITIAL)

    def elapsed(self, chat_id: int) -> float:
        return time.monotonic() - self._last_call.get(chat_id, 0)

    def is_ready(self, chat_id: int) -> bool:
        return self.elapsed(chat_id) >= self.get(chat_id)

    def record_call(self, chat_id: int) -> None:
        self._last_call[chat_id] = time.monotonic()

    def on_success(self, chat_id: int) -> None:
        cur = self._current_cd.get(chat_id, AI_COOLDOWN_INITIAL)
        self._current_cd[chat_id] = max(AI_COOLDOWN_MIN, cur - 5)

    def on_rate_limit(self, chat_id: int) -> None:
        cur = self._current_cd.get(chat_id, AI_COOLDOWN_INITIAL)
        new = min(AI_COOLDOWN_MAX, cur * 1.5)
        self._current_cd[chat_id] = new
        log.info("⏫ Cooldown чат %d: %.0f → %.0fс", chat_id, cur, new)


class BurstController:
    def __init__(self):
        self._ts: deque[float] = deque()

    def _clean(self) -> None:
        now = time.monotonic()
        while self._ts and now - self._ts[0] > BURST_WINDOW:
            self._ts.popleft()

    def is_allowed(self) -> bool:
        self._clean()
        return len(self._ts) < BURST_LIMIT

    def record(self) -> None:
        self._ts.append(time.monotonic())

    def wait_time(self) -> float:
        self._clean()
        if self.is_allowed():
            return 0.0
        return BURST_WINDOW - (time.monotonic() - self._ts[0]) + 0.1

    def count(self) -> int:
        self._clean()
        return len(self._ts)


# ─── Глобальные экземпляры ──────────────────────────────────────────────────
_cooldown        = AdaptiveCooldown()
_burst           = BurstController()

_ai_cache:       OrderedDict[str, dict] = OrderedDict()
_ai_calls_count: int                    = 0

_processed_msgs  = SafeBoundedSet(PROCESSED_MSG_MAX)

_state_write_lock    = asyncio.Lock()
_processed_lock      = asyncio.Lock()
_scan_semaphore      = asyncio.Semaphore(MAX_BATCH_CONCURRENT)

_state_last_change:  float = 0.0
_state_changed       = asyncio.Event()

_service_chat_id:    int | None = None
_dashboard_msg_id:   int | None = None
_dashboard_prev_txt: str        = ""
_last_ts_update:     float      = 0.0

_scan_in_progress:   bool       = False
_my_id:              int | None = None

# task_notifications: str(notification_msg_id) → str(task_key)
# Простая плоская структура, без статусов.
_task_notifications: dict[str, str] = {}

# batch_notifications: str(notification_msg_id) → list[str(task_key)]
# Для батч-уведомлений: msg_id → [task_key1, task_key2, ...]
_batch_notifications: dict[str, list[str]] = {}

_notif_lock = asyncio.Lock()
# ────────────────────────────────────────────────────────────────────────────


# ═══════════════════════════════════════════════════════════════════════════
# TASK NOTIFICATIONS — плоская структура: msg_id → task_key
# ═══════════════════════════════════════════════════════════════════════════

def load_task_notifications() -> None:
    global _task_notifications
    if not Path(TASK_NOTIFICATIONS_FILE).exists():
        return
    try:
        data = json.loads(Path(TASK_NOTIFICATIONS_FILE).read_text(encoding="utf-8"))
        if not isinstance(data, dict):
            return
        # Миграция старого формата {msg_id: {"task_key": ..., "status": ...}}
        # → нового {msg_id: task_key}
        migrated: dict[str, str] = {}
        for k, v in data.items():
            if isinstance(v, dict):
                migrated[k] = v.get("task_key", "")
            elif isinstance(v, str):
                migrated[k] = v
        _task_notifications = {k: v for k, v in migrated.items() if v}
        log.info("📂 Загружено %d task notifications", len(_task_notifications))
    except Exception as e:
        log.error("⚠️  Не удалось загрузить %s: %s", TASK_NOTIFICATIONS_FILE, e)


def _save_task_notifications_sync() -> None:
    if DRY_RUN:
        return
    try:
        Path(TASK_NOTIFICATIONS_FILE).write_text(
            json.dumps(_task_notifications, ensure_ascii=False, indent=2),
            encoding="utf-8",
        )
    except OSError as e:
        log.error("⚠️  Не удалось сохранить task_notifications: %s", e)


async def register_task_notification(notification_msg_id: int, task_key: str) -> None:
    """Сохраняет связь notification_msg_id → task_key."""
    async with _notif_lock:
        _task_notifications[str(notification_msg_id)] = task_key
        _save_task_notifications_sync()
    log.info("🔗 Notification: msg=%d → task=%s", notification_msg_id, task_key)


async def remove_task_notification(notification_msg_id: int) -> None:
    """Удаляет запись после закрытия задачи."""
    async with _notif_lock:
        _task_notifications.pop(str(notification_msg_id), None)
        _save_task_notifications_sync()


# ═══════════════════════════════════════════════════════════════════════════
# ПЕРСИСТЕНТНАЯ ДЕДУПЛИКАЦИЯ
# ═══════════════════════════════════════════════════════════════════════════

def load_processed_msgs() -> None:
    if Path(PROCESSED_MSG_FILE).exists():
        try:
            data = json.loads(Path(PROCESSED_MSG_FILE).read_text(encoding="utf-8"))
            if isinstance(data, list):
                _processed_msgs.load_from_list(data)
            log.info("📂 Загружено %d processed msgs", len(_processed_msgs))
        except Exception as e:
            log.error("⚠️  Не удалось загрузить %s: %s", PROCESSED_MSG_FILE, e)


async def flush_processed_msgs() -> None:
    if DRY_RUN:
        return
    async with _processed_lock:
        try:
            Path(PROCESSED_MSG_FILE).write_text(
                json.dumps(_processed_msgs.to_list(), ensure_ascii=False),
                encoding="utf-8"
            )
        except OSError as e:
            log.error("⚠️  Не удалось сохранить processed_msgs: %s", e)


# ═══════════════════════════════════════════════════════════════════════════
# СЛУЖЕБНЫЙ ЧАТ
# ═══════════════════════════════════════════════════════════════════════════

async def init_service_chat(client: TelegramClient) -> None:
    """
    Находит служебный чат по названию или создаёт новый.
    НЕ читает result.chats — ищет чат в диалогах после создания.
    """
    global _service_chat_id

    async for dialog in client.iter_dialogs(limit=200):
        if dialog.name == SERVICE_CHAT_TITLE:
            _service_chat_id = dialog.id
            log.info("📬 Служебный чат найден: %s (id=%d)", SERVICE_CHAT_TITLE, _service_chat_id)
            return

    log.info("📬 Создаю служебный чат «%s»...", SERVICE_CHAT_TITLE)
    try:
        from telethon.tl.functions.messages import CreateChatRequest
        await client(CreateChatRequest(users=[], title=SERVICE_CHAT_TITLE))
    except Exception as e:
        log.error("⚠️  Не удалось создать служебный чат: %s", e)
        return

    for attempt in range(1, 6):
        await asyncio.sleep(attempt)
        async for dialog in client.iter_dialogs(limit=50):
            if dialog.name == SERVICE_CHAT_TITLE:
                _service_chat_id = dialog.id
                log.info("📬 Служебный чат создан: id=%d (попытка %d)", _service_chat_id, attempt)
                return
        log.info("📬 Чат ещё не виден, жду... (попытка %d/5)", attempt)

    log.error("❌ Не удалось найти служебный чат после создания")


async def send_to_service(client: TelegramClient, text: str) -> int | None:
    """Отправляет сообщение в служебный чат. Возвращает message.id."""
    target = _service_chat_id or "me"
    try:
        msg = await client.send_message(target, text, parse_mode="md")
        return msg.id
    except Exception as e:
        log.error("⚠️  send_to_service: %s", e)
        if target != "me":
            try:
                msg = await client.send_message("me", text, parse_mode="md")
                return msg.id
            except Exception:
                pass
    return None


# ═══════════════════════════════════════════════════════════════════════════
# УВЕДОМЛЕНИЯ О ЗАДАЧАХ — batching при сканировании
# ═══════════════════════════════════════════════════════════════════════════

async def notify_tasks_batch(client: TelegramClient,
                              tasks: list[tuple[str, str, str]]) -> None:
    """
    Отправляет одно сообщение со всеми новыми задачами из скана.
    tasks: список (chat_name, task_summary, task_key)
    Для каждой задачи сохраняет notification_msg_id → task_key.
    """
    if not tasks:
        return

    if len(tasks) == 1:
        chat_name, task_summary, task_key = tasks[0]
        text = (
            f"📌 *Новая задача*\n"
            f"Задача: {task_summary}\n"
            f"Источник: {chat_name}\n\n"
            f"Ответьте `done` чтобы отметить выполненной."
        )
        msg_id = await send_to_service(client, text)
        if msg_id:
            await register_task_notification(msg_id, task_key)
        return

    # Сортируем задачи в том же порядке что Dashboard (по timestamp DESC)
    state = load_state()
    task_order = {tk: i for i, tk in enumerate(
        sorted(state["tasks"].keys(), 
               key=lambda k: state["tasks"][k].get("timestamp", ""), 
               reverse=True)
    )}
    tasks_sorted = sorted(tasks, key=lambda t: task_order.get(t[2], 9999))
    
    lines = [f"📌 *Найдено новых задач: {len(tasks_sorted)}*\n"]
    task_keys = []
    for i, (chat_name, task_summary, task_key) in enumerate(tasks_sorted, start=1):
        lines.append(f"{i}. {task_summary}  [{chat_name}]")
        task_keys.append(task_key)
    
    lines.append(
        "\nЧтобы закрыть задачу, ответьте на это сообщение:\n"
        "`done 1`\n`done 2`\n`сделано 3`"
    )
    
    msg_id = await send_to_service(client, "\n".join(lines))
    if msg_id:
        async with _notif_lock:
            _batch_notifications[str(msg_id)] = task_keys


async def notify_single_task(client: TelegramClient,
                              chat_name: str, task_summary: str,
                              task_key: str) -> None:
    """Отправляет уведомление об одной задаче (realtime, не из скана)."""
    text = (
        f"📌 *Новая задача*\n"
        f"Задача: {task_summary}\n"
        f"Источник: {chat_name}\n\n"
        f"Ответьте `done` чтобы отметить выполненной."
    )
    msg_id = await send_to_service(client, text)
    if msg_id:
        await register_task_notification(msg_id, task_key)


# ═══════════════════════════════════════════════════════════════════════════
# ФИЛЬТРАЦИЯ
# ═══════════════════════════════════════════════════════════════════════════

def is_filtered_out(entity) -> bool:
    if isinstance(entity, Channel) and getattr(entity, "broadcast", False):
        return True
    if isinstance(entity, User) and getattr(entity, "bot", False):
        return True
    return False


def should_analyze(is_private: bool, is_group: bool, is_out: bool,
                   mentioned: bool, reply_to) -> bool:
    if is_private:
        return not is_out
    if is_group:
        return True
    return False


def is_junk_message(text: str | None) -> bool:
    if not text:
        return True
    if len(text.strip()) < 2:
        return True
    stripped = re.sub(
        r'[\U00010000-\U0010ffff\U00002600-\U000027BF\s\W]+',
        '', text, flags=re.UNICODE
    )
    if not stripped:
        return True
    if text.strip().lower() in JUNK_MESSAGES:
        return True
    return False


def truncate_for_ai(text: str) -> str:
    words = text.split()
    limit = int(MAX_TOKEN_ESTIMATE * 0.75)
    if len(words) <= limit:
        return text
    return " ".join(words[:limit]) + " [...]"


def text_hash(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


# ═══════════════════════════════════════════════════════════════════════════
# AI / MOCK / АНАЛИЗ
# ═══════════════════════════════════════════════════════════════════════════

def mock_analyze(text: str) -> dict:
    text_lower   = text.lower()
    has_question = "?" in text
    task_words   = ["нужно", "надо", "сделай", "проверь", "исправь",
                    "посмотри", "не забудь", "подготовь", "можешь"]
    has_request  = any(w in text_lower for w in
                       ["можешь", "помоги", "пришли", "сделай", "когда", "где", "как"])
    is_task      = any(w in text_lower for w in task_words)
    needs_reply  = has_question or has_request or is_task
    priority     = 4 if has_question else (3 if (has_request or is_task) else 1)
    reason       = ("вопрос" if has_question else
                    "задача/просьба" if is_task else
                    "просьба" if has_request else "информация")
    task_summary = text[:80] if is_task else ""
    return {
        "needs_reply":  needs_reply,
        "priority":     priority,
        "reason":       reason,
        "is_task":      is_task,
        "task_summary": task_summary,
    }


def _safe_parse_json(raw: str) -> dict | None:
    try:
        clean = (raw.strip()
                 .removeprefix("```json")
                 .removeprefix("```")
                 .removesuffix("```")
                 .strip())
        return json.loads(clean)
    except (json.JSONDecodeError, AttributeError):
        m = re.search(r'\{.*\}', raw, re.DOTALL)
        if m:
            try:
                return json.loads(m.group())
            except json.JSONDecodeError:
                pass
        log.error("⚠️  Не удалось распарсить JSON от AI")
        return None


def _validate_ai_result(result: dict) -> dict:
    result["needs_reply"]  = bool(result.get("needs_reply", True))
    result["is_task"]      = bool(result.get("is_task", False))
    result["task_summary"] = str(result.get("task_summary", ""))[:80]
    result["reason"]       = str(result.get("reason", "—"))[:200]
    try:
        p = int(result.get("priority", 3))
    except (TypeError, ValueError):
        p = 3
    result["priority"] = max(1, min(5, p))
    return result


async def analyze_with_ai(text: str, chat_id: int, max_retries: int = 3) -> dict:
    global _ai_calls_count

    h = text_hash(text)
    if h in _ai_cache:
        log.info("CACHE HIT")
        _ai_cache.move_to_end(h)
        return _ai_cache[h]

    if _ai_calls_count >= MAX_AI_CALLS_PER_RUN:
        log.warning("🚫 Лимит AI вызовов (%d), использую mock", MAX_AI_CALLS_PER_RUN)
        return mock_analyze(text)

    if not _cooldown.is_ready(chat_id):
        remaining = _cooldown.get(chat_id) - _cooldown.elapsed(chat_id)
        log.info("AI SKIPPED (cooldown): чат %d, ещё %.0fс", chat_id, remaining)
        return mock_analyze(text)

    wait = _burst.wait_time()
    if wait > 0:
        log.info("AI BURST: жду %.1fс", wait)
        await asyncio.sleep(wait)

    _cooldown.record_call(chat_id)

    for attempt in range(1, max_retries + 1):
        try:
            log.info("🤖 OpenAI #%d попытка %d | чат %d",
                     _ai_calls_count + 1, attempt, chat_id)
            response = await openai_client.chat.completions.create(
                model=OPENAI_MODEL,
                messages=[{"role": "user",
                           "content": OPENAI_PROMPT.format(text=text)}],
                response_format={"type": "json_object"},
                timeout=15,
            )
            raw    = response.choices[0].message.content
            result = _safe_parse_json(raw)
            if result is None:
                return FALLBACK

            result = _validate_ai_result(result)

            _ai_cache[h] = result
            if len(_ai_cache) > AI_CACHE_MAX_SIZE:
                _ai_cache.popitem(last=False)

            _ai_calls_count += 1
            _burst.record()
            _cooldown.on_success(chat_id)
            return result

        except Exception as e:
            err = str(e)
            if "429" in err or "rate_limit" in err.lower():
                _cooldown.on_rate_limit(chat_id)
                wait_sec = 30 * attempt
                log.warning("⏳ Rate limit — жду %dс (попытка %d/%d)",
                             wait_sec, attempt, max_retries)
                await asyncio.sleep(wait_sec)
            elif "timeout" in err.lower() or "timed out" in err.lower():
                log.warning("⏱️  Timeout попытка %d/%d", attempt, max_retries)
                await asyncio.sleep(5 * attempt)
            else:
                log.error("⚠️  OpenAI ошибка (детали скрыты)")
                return FALLBACK

    log.error("⚠️  OpenAI: все %d попыток исчерпаны, fallback", max_retries)
    return FALLBACK


async def run_analysis(text: str, chat_id: int = 0) -> dict:
    if not USE_AI:
        return mock_analyze(text)
    return await analyze_with_ai(truncate_for_ai(text), chat_id)


# ═══════════════════════════════════════════════════════════════════════════
# ПРИОРИТЕТ
# ═══════════════════════════════════════════════════════════════════════════

def aged_priority(base_priority: float, hours_ago: float) -> float:
    if hours_ago <= 2:
        return base_priority + hours_ago * 0.5
    elif hours_ago <= 24:
        return base_priority + 1.0
    else:
        penalty = min((hours_ago - 24) / 48, 2.0)
        return base_priority + 1.0 - penalty


def live_priority(entry: dict) -> float:
    try:
        added_at  = datetime.fromisoformat(entry["timestamp"])
        hours_old = (datetime.now(timezone.utc) - added_at).total_seconds() / 3600
        base = max(1.0, min(5.0, entry["priority"] - min(hours_old / 4, 3.0)))
        return aged_priority(base, hours_old)
    except Exception:
        return float(entry.get("priority", 3))


def msg_hours_ago(entry: dict) -> float:
    try:
        date_str = entry.get("msg_date") or entry.get("timestamp")
        msg_dt   = datetime.fromisoformat(date_str)
        if msg_dt.tzinfo is None:
            msg_dt = msg_dt.replace(tzinfo=timezone.utc)
        return (datetime.now(timezone.utc) - msg_dt).total_seconds() / 3600
    except Exception:
        return 0.0


# ═══════════════════════════════════════════════════════════════════════════
# STATE
# ═══════════════════════════════════════════════════════════════════════════

def load_state() -> dict:
    for path in [STATE_FILE, STATE_FILE + ".bak"]:
        if Path(path).exists():
            try:
                with open(path, "r", encoding="utf-8") as f:
                    data = json.load(f)
                if path.endswith(".bak"):
                    log.warning("⚠️  Загружен резервный state")
                if "tasks" not in data:
                    data["tasks"] = {}
                # Миграция: убираем устаревшие поля
                for entry in data.get("pending", {}).values():
                    entry.pop("preview", None)
                for entry in data.get("tasks", {}).values():
                    entry.pop("original_message", None)
                    entry.pop("preview", None)
                    entry.pop("status", None)  # статусы больше не нужны
                return data
            except (json.JSONDecodeError, OSError) as e:
                log.error("⚠️  Не удалось загрузить %s: %s", path, e)
    return {"pending": {}, "tasks": {}}


def _save_state_sync(state: dict) -> None:
    if DRY_RUN:
        return
    tmp = STATE_FILE + ".tmp"
    try:
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(state, f, ensure_ascii=False, indent=2)
        current = Path(STATE_FILE)
        if current.exists():
            current.replace(STATE_FILE + ".bak")
        Path(tmp).replace(STATE_FILE)
    except OSError as e:
        log.error("⚠️  Не удалось сохранить state: %s", e)
        Path(tmp).unlink(missing_ok=True)


async def modify_state(fn) -> None:
    global _state_last_change
    async with _state_write_lock:
        state  = load_state()
        result = fn(state)
        if asyncio.iscoroutine(result):
            await result
        _save_state_sync(state)
    _state_last_change = time.monotonic()
    _state_changed.set()


# ─── Pending ────────────────────────────────────────────────────────────────

def state_add_pending(state: dict, chat_id: int, msg_id: int, name: str,
                      priority: float, reason: str,
                      msg_date: datetime | None = None) -> None:
    key = f"{chat_id}_{msg_id}"
    if key in state["pending"]:
        log.info("DEDUP SKIP (pending): %s", key)
        return
    if len(state["pending"]) >= MAX_PENDING:
        oldest = min(state["pending"],
                     key=lambda k: state["pending"][k]["timestamp"])
        del state["pending"][oldest]

    real_date = msg_date or datetime.now(timezone.utc)
    if real_date.tzinfo is None:
        real_date = real_date.replace(tzinfo=timezone.utc)

    state["pending"][key] = {
        "chat_id":     chat_id,
        "msg_id":      msg_id,
        "name":        name,
        "priority":    priority,
        "reason":      reason,
        "needs_reply": True,
        "msg_date":    real_date.isoformat(),
        "timestamp":   datetime.now(timezone.utc).isoformat(),
    }
    log.info("NEW PENDING: %s (%.1f)", name, priority)


def state_remove_chat(state: dict, chat_id: int) -> None:
    keys = [k for k, v in state["pending"].items() if v["chat_id"] == chat_id]
    for k in keys:
        del state["pending"][k]
    if keys:
        log.info("STATE CLEANED (replied): чат %d, удалено %d", chat_id, len(keys))


# ─── Tasks ──────────────────────────────────────────────────────────────────

def state_add_task(state: dict, chat_id: int, msg_id: int, chat_name: str,
                   task_summary: str, priority: float,
                   msg_date: datetime | None = None) -> bool:
    """Добавляет задачу. Возвращает True если добавлена (не дубликат)."""
    key = f"{chat_id}_{msg_id}"
    if key in state["tasks"]:
        log.info("DEDUP SKIP (task): %s", key)
        return False
    if len(state["tasks"]) >= MAX_TASKS:
        oldest = min(state["tasks"],
                     key=lambda k: state["tasks"][k]["timestamp"])
        del state["tasks"][oldest]

    real_date = msg_date or datetime.now(timezone.utc)
    if real_date.tzinfo is None:
        real_date = real_date.replace(tzinfo=timezone.utc)

    state["tasks"][key] = {
        "chat_id":      chat_id,
        "msg_id":       msg_id,
        "chat_name":    chat_name,
        "task_summary": task_summary,
        "priority":     priority,
        "msg_date":     real_date.isoformat(),
        "timestamp":    datetime.now(timezone.utc).isoformat(),
    }
    log.info("NEW TASK: %s | %s", chat_name, task_summary[:60])
    return True


def state_remove_task_by_key(state: dict, task_key: str) -> str | None:
    """Физически удаляет задачу по ключу. Возвращает task_summary или None."""
    entry = state["tasks"].pop(task_key, None)
    return entry.get("task_summary", "") if entry else None


def state_remove_task_by_index(state: dict, index: int) -> str | None:
    """Физически удаляет задачу по номеру (1-based). Возвращает task_summary."""
    tasks_sorted = sorted(
        state["tasks"].items(),
        key=lambda kv: kv[1].get("timestamp", ""),
        reverse=True
    )
    if index < 1 or index > len(tasks_sorted):
        return None
    key, entry = tasks_sorted[index - 1]
    del state["tasks"][key]
    return entry["task_summary"]


def state_get_task(state: dict, task_key: str) -> dict | None:
    return state["tasks"].get(task_key)


# ═══════════════════════════════════════════════════════════════════════════
# DASHBOARD
# ═══════════════════════════════════════════════════════════════════════════

def _format_wait(hours: float) -> str:
    minutes = int(hours * 60)
    if minutes < 1:   return "только что"
    if minutes < 60:  return f"{minutes} мин"
    h, m = divmod(minutes, 60)
    return f"{h}ч {m}м" if m else f"{h}ч"


def _get_priority_circle(priority: float) -> str:
    """Возвращает цветной кружок на основе приоритета."""
    if priority >= 5:
        return "🔴"
    elif priority >= 3:
        return "🟡"
    else:
        return "⚪"


def _build_dashboard_body(state: dict) -> str:
    pending = state.get("pending", {})
    tasks   = state.get("tasks", {})

    # ── Pending chats ─────────────────────────────────────────────────────
    if not pending:
        pending_block = "✅ Все чаты обработаны"
    else:
        scored = sorted(pending.values(), key=live_priority, reverse=True)

        high   = sum(1 for e in scored if live_priority(e) >= 5)
        medium = sum(1 for e in scored if 3 <= live_priority(e) < 5)
        low    = sum(1 for e in scored if live_priority(e) < 3)

        rows = [
            f"  {_get_priority_circle(live_priority(e))} {e['name']}  ({_format_wait(msg_hours_ago(e))})"
            for e in scored[:DASHBOARD_TOP_N]
        ]
        # Индикаторы показываются ВСЕГДА, даже если значение 0
        pending_block = f"🔴 {high}  🟡 {medium}  ⚪ {low}\n" + "\n".join(rows)

    # ── Task Inbox ────────────────────────────────────────────────────────
    if not tasks:
        tasks_block = "  (нет активных задач)"
    else:
        tasks_sorted = sorted(
            tasks.values(),
            key=lambda e: e.get("timestamp", ""),
            reverse=True,
        )[:DASHBOARD_TOP_N]
        rows = [
            f"  • {e['task_summary'] or e['chat_name']}  [{e['chat_name']}]"
            for e in tasks_sorted
        ]
        tasks_block = "\n".join(rows)

    lines = [
        "📊 *Dashboard*",
        f"Pending: {len(pending)}  |  Задачи: {len(tasks)}",
        f"🤖 AI: {_ai_calls_count}/{MAX_AI_CALLS_PER_RUN}  "
        f"|  Burst: {_burst.count()}/{BURST_LIMIT}",
        "",
        "💬 *Ожидают ответа:*",
        pending_block,
        "",
        "📌 *Найденные задачи:*",
        tasks_block,
    ]
    return "\n".join(lines)


def build_dashboard_text(state: dict) -> str:
    """Строит dashboard. Без таймстампа - он не должен быть причиной для обновления."""
    body    = _build_dashboard_body(state)
    dry     = "\n⚠️ DRY-RUN" if DRY_RUN else ""
    full    = f"{body}{dry}"
    return full


def _load_dashboard_msg_id() -> int | None:
    try:
        txt = Path(DASHBOARD_MSG_FILE).read_text().strip()
        return int(txt) if txt else None
    except (FileNotFoundError, ValueError):
        return None


def _save_dashboard_msg_id(msg_id: int) -> None:
    try:
        Path(DASHBOARD_MSG_FILE).write_text(str(msg_id))
    except OSError as e:
        log.error("⚠️  Не удалось сохранить dashboard msg_id: %s", e)


async def _dashboard_is_last_message(client: TelegramClient, target, dashboard_msg_id: int) -> bool:
    """Проверяет, является ли dashboard последним сообщением в чате."""
    try:
        # Получаем последнее сообщение в чате
        async for msg in client.iter_messages(target, limit=1):
            return msg.id == dashboard_msg_id
    except Exception:
        return True  # Если ошибка - не трогаем


async def init_dashboard(client: TelegramClient) -> None:
    """
    Переиспользует существующий dashboard или создаёт ровно один новый.
    Никогда не создаёт дубли — даже после рестарта.
    """
    global _dashboard_msg_id
    target   = _service_chat_id or "me"
    saved_id = _load_dashboard_msg_id()

    if saved_id:
        try:
            await client.edit_message(target, saved_id,
                                      "📊 *Userbot запущен...*",
                                      parse_mode="md")
            _dashboard_msg_id = saved_id
            log.info("📌 Dashboard: переиспользую id=%d", saved_id)
            return
        except (MessageIdInvalidError, ValueError):
            log.warning("⚠️  Старый dashboard недоступен — создаю новый")
        except MessageNotModifiedError:
            _dashboard_msg_id = saved_id
            log.info("📌 Dashboard: переиспользую id=%d (not modified)", saved_id)
            return
        except Exception as e:
            log.warning("⚠️  Dashboard edit failed: %s — создаю новый", e)

    msg = await client.send_message(target, "📊 *Userbot запущен...*",
                                    parse_mode="md")
    _dashboard_msg_id = msg.id
    _save_dashboard_msg_id(msg.id)
    log.info("📌 Dashboard создан: id=%d", msg.id)


async def dashboard_loop(client: TelegramClient) -> None:
    global _dashboard_prev_txt, _dashboard_msg_id

    target = _service_chat_id or "me"
    log.info("🔄 Dashboard loop запущен")

    while True:
        try:
            try:
                await asyncio.wait_for(
                    _state_changed.wait(),
                    timeout=DASHBOARD_UPDATE_INTERVAL
                )
                _state_changed.clear()

                # Дебаунс: ждём пока изменения успокоятся
                while True:
                    await asyncio.sleep(DASHBOARD_DEBOUNCE_SEC)
                    if time.monotonic() - _state_last_change < DASHBOARD_DEBOUNCE_SEC:
                        _state_changed.clear()
                        continue
                    break

            except asyncio.TimeoutError:
                pass

            if _dashboard_msg_id is None:
                continue

            state     = load_state()
            full_text = build_dashboard_text(state)

            # Сравниваем ТОЛЬКО содержимое, без таймстампа
            if full_text == _dashboard_prev_txt:
                continue

            # Проверяем, является ли dashboard последним сообщением (ПРОБЛЕМА 5)
            is_last = await _dashboard_is_last_message(client, target, _dashboard_msg_id)
            
            if not is_last:
                # Dashboard не последний - нужно переместить его вниз
                log.debug("📊 Dashboard не последний, переместить вниз")
                try:
                    await client.delete_messages(target, [_dashboard_msg_id])
                except Exception as e:
                    log.debug("⚠️  delete dashboard: %s", e)
                
                try:
                    msg = await client.send_message(target, full_text, parse_mode="md")
                    _dashboard_msg_id = msg.id
                    _save_dashboard_msg_id(msg.id)
                    _dashboard_prev_txt = full_text
                    log.debug("📊 Dashboard переместился вниз: id=%d", msg.id)
                except Exception as e:
                    log.error("⚠️  Не удалось переместить dashboard: %s", e)
                continue

            # Есть изменения - пытаемся редактировать (dashboard на месте)
            try:
                await client.edit_message(target, _dashboard_msg_id,
                                          full_text, parse_mode="md")
                _dashboard_prev_txt = full_text
                log.debug("📊 Dashboard обновлён (edit)")

            except MessageIdInvalidError:
                # Dashboard потерян - создаём новый
                log.warning("⚠️  Dashboard msg_id невалиден, создаю новый")
                try:
                    msg = await client.send_message(target, full_text, parse_mode="md")
                    _dashboard_msg_id = msg.id
                    _save_dashboard_msg_id(msg.id)
                    _dashboard_prev_txt = full_text
                    log.info("📌 Dashboard пересоздан: id=%d", msg.id)
                except Exception as e:
                    log.error("⚠️  Не удалось отправить новый dashboard: %s", e)

            except MessageNotModifiedError:
                # Telegram игнорирует потому что текст не изменился
                # Это нормально - значит мы синхронизированы
                pass

        except FloodWaitError as e:
            log.warning("⏳ Dashboard FloodWait: жду %dс (без повторных попыток)", e.seconds)
            await asyncio.sleep(e.seconds + 5)
            # После флудвейта НЕ пытаемся обновить - просто ждём

        except asyncio.CancelledError:
            log.info("🔄 Dashboard loop остановлен")
            return

        except Exception as e:
            log.error("⚠️  Dashboard loop: %s", e)
            await asyncio.sleep(DASHBOARD_UPDATE_INTERVAL)


# ═══════════════════════════════════════════════════════════════════════════
# СКАНИРОВАНИЕ ДИАЛОГОВ
# ═══════════════════════════════════════════════════════════════════════════

async def _analyze_one_dialog(dialog, now: datetime) -> tuple | None:
    if is_filtered_out(dialog.entity):
        return None

    msg = dialog.message
    if msg is None or msg.out:
        return None

    unread = getattr(dialog, "unread_count", 0) or 0
    if unread == 0:
        return None

    key = f"{dialog.id}_{msg.id}"
    if await _processed_msgs.contains_or_add(key):
        return None

    hours_ago = (now - msg.date).total_seconds() / 3600
    text      = msg.text or ""

    log.info("🔎 %s | unread=%d", dialog.name, unread)

    if text and not is_junk_message(text):
        result = await run_analysis(text, chat_id=dialog.id)
    else:
        result = {"needs_reply": True, "priority": 2, "reason": "медиа/стикер",
                  "is_task": False, "task_summary": ""}

    del text

    is_short = len((msg.text or "").strip()) < 10
    if is_short and not result.get("needs_reply", True):
        log.info("⏭️  Пропускаю (короткое + no reply): %s", dialog.name)
        return None

    unread_bonus = min(unread / 10, 1.0)
    final_p = aged_priority(result["priority"] + unread_bonus, hours_ago)

    return (
        dialog.id,
        msg.id,
        dialog.name,
        final_p,
        result["reason"],
        msg.date,
        result["is_task"],
        result["task_summary"],
    )


async def run_scan(client: TelegramClient, reason: str = "плановый") -> None:
    global _scan_in_progress

    if _scan_in_progress:
        log.info("⏭️  Скан уже идёт, пропускаю (%s)", reason)
        return

    _scan_in_progress = True
    log.info("🔍 Скан диалогов [%s]...", reason)

    try:
        now     = datetime.now(timezone.utc)
        dialogs = [d async for d in client.iter_dialogs(limit=DIALOGS_LIMIT)]
        log.info("📋 Загружено %d диалогов", len(dialogs))

        out_ids = [d.id for d in dialogs if d.message and d.message.out]
        if out_ids:
            async def _clean(s):
                for cid in out_ids:
                    state_remove_chat(s, cid)
            await modify_state(_clean)

        async def _bounded(dialog):
            async with _scan_semaphore:
                return await _analyze_one_dialog(dialog, now)

        results = await asyncio.gather(*[_bounded(d) for d in dialogs],
                                       return_exceptions=True)
        to_add = [r for r in results if r is not None and not isinstance(r, Exception)]

        new_tasks: list[tuple[str, str, str]] = []

        if to_add:
            def _batch_add(state):
                for row in to_add:
                    (chat_id, msg_id, name, priority,
                     reason_str, msg_date, is_task, task_summary) = row
                    state_add_pending(state, chat_id, msg_id, name,
                                      priority, reason_str, msg_date=msg_date)
                    if is_task and task_summary:
                        added = state_add_task(state, chat_id, msg_id, name,
                                               task_summary, priority, msg_date=msg_date)
                        if added:
                            new_tasks.append((name, task_summary, f"{chat_id}_{msg_id}"))
            await modify_state(_batch_add)

        # Батч-уведомление: одно сообщение на все новые задачи
        if new_tasks:
            await notify_tasks_batch(client, new_tasks)

        await flush_processed_msgs()

        log.info("✅ Скан завершён: добавлено %d, pending=%d, tasks=%d",
                 len(to_add),
                 len(load_state().get("pending", {})),
                 len(load_state().get("tasks", {})))

    except Exception as e:
        log.error("⚠️  Ошибка при скане: %s", e, exc_info=True)
    finally:
        _scan_in_progress = False


async def rescan_loop(client: TelegramClient) -> None:
    log.info("🔄 Rescan loop запущен (каждые %dс)", RESCAN_INTERVAL)
    while True:
        try:
            await asyncio.sleep(RESCAN_INTERVAL)
            await run_scan(client, reason="периодический")
        except asyncio.CancelledError:
            log.info("🔄 Rescan loop остановлен")
            return
        except Exception as e:
            log.error("⚠️  Rescan loop: %s", e)
            await asyncio.sleep(60)


# ═══════════════════════════════════════════════════════════════════════════
# HANDLERS
# ═══════════════════════════════════════════════════════════════════════════

def setup_handlers(client: TelegramClient) -> None:

    @client.on(events.NewMessage(incoming=True))
    async def on_incoming(event):
        try:
            msg  = event.message
            text = msg.text or msg.message or ""

            if not text and not msg.media:
                return

            key = f"{event.chat_id}_{msg.id}"
            if await _processed_msgs.contains_or_add(key):
                return

            sender = await event.get_sender()
            chat   = await event.get_chat()

            if is_filtered_out(sender) or is_filtered_out(chat):
                return
            if not should_analyze(event.is_private, event.is_group,
                                   False, msg.mentioned, msg.reply_to):
                return

            name = (getattr(chat, "title", None) or
                    getattr(sender, "first_name", None) or "Unknown")

            if text and not is_junk_message(text):
                result = await run_analysis(text, chat_id=event.chat_id)
            else:
                result = {"needs_reply": True, "priority": 2,
                          "reason": "медиа/стикер",
                          "is_task": False, "task_summary": ""}

            del text

            is_short  = len((msg.text or "").strip()) < 10
            needs_add = result.get("needs_reply", True)
            if is_short and not needs_add:
                log.info("💬 Пропускаю (короткое + no reply): %s", name)
                return

            final_p  = aged_priority(result["priority"], 0.0)
            chat_id  = event.chat_id
            msg_id   = msg.id
            msg_date = msg.date
            is_task  = result.get("is_task", False)
            task_sum = result.get("task_summary", "")
            task_key = f"{chat_id}_{msg_id}"
            task_added = False

            async def _add(s):
                nonlocal task_added
                state_add_pending(s, chat_id, msg_id, name,
                                  final_p, result["reason"], msg_date=msg_date)
                if is_task and task_sum:
                    task_added = state_add_task(s, chat_id, msg_id, name,
                                                task_sum, final_p, msg_date=msg_date)
            await modify_state(_add)

            log.info("🔔 pending: %s | p=%.1f | task=%s", name, final_p, is_task)

            # Realtime — одиночное уведомление
            if is_task and task_sum and task_added:
                await notify_single_task(client, name, task_sum, task_key)

        except Exception as e:
            log.error("⚠️  on_incoming: %s", e, exc_info=True)

    @client.on(events.NewMessage(outgoing=True))
    async def on_outgoing(event):
        try:
            msg_text = event.message.text or ""

            # Игнорируем команды
            if msg_text.startswith("/"):
                return
            # Игнорируем сообщения в служебном чате (кроме "done")
            if _service_chat_id and event.chat_id == _service_chat_id:
                return
            if _my_id and event.chat_id == _my_id:
                return

            chat_id = event.chat_id
            await modify_state(lambda s: state_remove_chat(s, chat_id))
        except Exception as e:
            log.error("⚠️  on_outgoing: %s", e, exc_info=True)

    @client.on(events.MessageEdited(incoming=True))
    async def on_edited(event):
        try:
            text = event.message.text or ""
            if not text or is_junk_message(text):
                return

            sender = await event.get_sender()
            chat   = await event.get_chat()
            if is_filtered_out(sender) or is_filtered_out(chat):
                return
            if not should_analyze(event.is_private, event.is_group,
                                   False, event.message.mentioned,
                                   event.message.reply_to):
                return

            name    = (getattr(chat, "title", None) or
                       getattr(sender, "first_name", None) or "Unknown")
            chat_id = event.chat_id
            result  = await run_analysis(text, chat_id=chat_id)
            del text

            final_p  = aged_priority(result.get("priority", 3), 0.0)
            msg_id   = event.message.id
            is_task  = result.get("is_task", False)
            task_sum = result.get("task_summary", "")
            task_key = f"{chat_id}_{msg_id}"
            task_added = False

            def _update(s):
                nonlocal task_added
                state_remove_chat(s, chat_id)
                if result.get("needs_reply", True):
                    state_add_pending(s, chat_id, msg_id, name,
                                      final_p, result.get("reason", "—"))
                if is_task and task_sum:
                    task_added = state_add_task(s, chat_id, msg_id, name,
                                                task_sum, final_p)
            await modify_state(_update)

            if is_task and task_sum and task_added:
                await notify_single_task(client, name, task_sum, task_key)
            log.info("✏️  Переоценено: %s | p=%.1f", name, final_p)

        except Exception as e:
            log.error("⚠️  on_edited: %s", e, exc_info=True)

    # ── Закрытие задачи (reply на уведомление с разными словами) ──────────────
    # Поддерживает: "done", "done 1", "done 2" для батч-уведомлений
    DONE_WORDS = (
        "done", "готово", "сделано", "выполнено", "ок", "okay",
        "закрыто", "*"
    )
    DONE_PATTERN = re.compile(
        r"^\s*(" + "|".join(re.escape(w) for w in DONE_WORDS) + r")(?:\s+(\d+))?\s*$",
        re.IGNORECASE
    )

    @client.on(events.NewMessage(outgoing=True))
    async def on_done_reply(event):
        """
        Пользователь отвечает (reply) на уведомление задачи.
        Поддерживает:
        - "done" — для single task
        - "done 1", "done 2" — для batch (номер задачи)
        """
        try:
            # Проверяем: это служебный чат и есть reply?
            if _service_chat_id and event.chat_id != _service_chat_id:
                return

            msg_text = event.message.text or ""
            match = DONE_PATTERN.match(msg_text)
            if not match:
                return

            reply_to_id = None
            if event.message.reply_to:
                reply_to_id = (
                    getattr(event.message.reply_to, "reply_to_msg_id", None)
                    or getattr(event.message.reply_to, "msg_id", None)
                )

            if reply_to_id is None:
                log.debug("on_done_reply: нет reply_to, игнорируем")
                return

            # Проверяем single task notification
            task_key = _task_notifications.get(str(reply_to_id))
            if task_key:
                # Single task — удаляем и логируем
                state     = load_state()
                task_info = state_get_task(state, task_key)
                t_summary = task_info["task_summary"] if task_info else task_key
                t_source  = task_info["chat_name"]    if task_info else "—"

                removed = [None]
                def _remove(s):
                    removed[0] = state_remove_task_by_key(s, task_key)
                await modify_state(_remove)
                await remove_task_notification(reply_to_id)
                log.info("✅ TASK DONE: %s [%s]", t_summary, t_source)
                
                # Удаляем сообщение пользователя и уведомление (ПРОБЛЕМА 3 & 4)
                target = _service_chat_id or "me"
                try:
                    await client.delete_messages(target, [event.message.id, reply_to_id])
                except Exception as e:
                    log.debug("⚠️  delete messages: %s", e)
                
                return

            # Проверяем batch notification
            async with _notif_lock:
                task_keys = _batch_notifications.get(str(reply_to_id))
            
            if not task_keys:
                log.debug("on_done_reply: reply_to_id=%s не найден в маппингах", reply_to_id)
                return

            # Получаем номер задачи из текста (если есть)
            task_index_str = match.group(2)
            if not task_index_str:
                log.debug("on_done_reply: батч ответ без номера, игнорируем")
                return

            task_index = int(task_index_str) - 1  # 0-based индекс
            if task_index < 0 or task_index >= len(task_keys):
                log.debug("on_done_reply: номер %d вне диапазона [1, %d]",
                         task_index + 1, len(task_keys))
                return

            # Удаляем задачу по индексу
            task_key = task_keys[task_index]
            state     = load_state()
            task_info = state_get_task(state, task_key)
            t_summary = task_info["task_summary"] if task_info else task_key
            t_source  = task_info["chat_name"]    if task_info else "—"

            removed = [None]
            def _remove(s):
                removed[0] = state_remove_task_by_key(s, task_key)
            await modify_state(_remove)

            log.info("✅ TASK DONE (batch): %s [%s] (номер %d)",
                    t_summary, t_source, task_index + 1)
            
            # Обновляем batch-уведомление: удаляем только выбранную задачу
            remaining_tasks = [tk for i, tk in enumerate(task_keys) if i != task_index]
            
            if remaining_tasks:
                # Есть ещё задачи — обновляем batch
                lines = [f"📌 *Найдено новых задач: {len(remaining_tasks)}*\n"]
                for i, tk in enumerate(remaining_tasks, start=1):
                    task_info = state_get_task(state, tk)
                    t_summary_rem = task_info["task_summary"] if task_info else tk
                    t_chat_rem = task_info["chat_name"] if task_info else "—"
                    lines.append(f"{i}. {t_summary_rem}  [{t_chat_rem}]")
                
                lines.append(
                    "\nЧтобы закрыть задачу, ответьте на это сообщение:\n"
                    "`done 1`\n`done 2`\n`сделано 3`"
                )
                
                target = _service_chat_id or "me"
                try:
                    await client.edit_message(target, reply_to_id, "\n".join(lines), parse_mode="md")
                    async with _notif_lock:
                        _batch_notifications[str(reply_to_id)] = remaining_tasks
                    log.info("📌 Batch обновлён (осталось %d задач)", len(remaining_tasks))
                except Exception as e:
                    log.debug("⚠️  edit batch notification: %s", e)
            else:
                # Нет больше задач — удаляем batch целиком
                target = _service_chat_id or "me"
                try:
                    await client.delete_messages(target, [reply_to_id])
                    async with _notif_lock:
                        _batch_notifications.pop(str(reply_to_id), None)
                    log.info("📌 Batch целиком удалён (нет больше задач)")
                except Exception as e:
                    log.debug("⚠️  delete batch notification: %s", e)
            
            # Удаляем сообщение пользователя (done 1, done 2...)
            target = _service_chat_id or "me"
            try:
                await client.delete_messages(target, [event.message.id])
            except Exception as e:
                log.debug("⚠️  delete user done message: %s", e)

        except Exception as e:
            log.error("⚠️  on_done_reply: %s", e, exc_info=True)

    # ── Команды ──────────────────────────────────────────────────────────────

    @client.on(events.NewMessage(outgoing=True, pattern=r"^/done\s+(.+)$"))
    async def on_done_cmd(event):
        """Снимает pending-чат по имени."""
        try:
            query   = event.pattern_match.group(1).strip().lower()
            removed = []
            def _remove(s):
                keys = [k for k, v in s["pending"].items()
                        if query in v["name"].lower()]
                for k in keys:
                    removed.append(s["pending"][k]["name"])
                    del s["pending"][k]
            await modify_state(_remove)
            names = ", ".join(f"«{n}»" for n in removed) if removed else None
            await send_to_service(client,
                f"✅ Удалено: {names}" if names else f"❓ Не найдено: «{query}»")
        except Exception as e:
            log.error("⚠️  /done: %s", e)

    @client.on(events.NewMessage(outgoing=True, pattern=r"^/tasks$"))
    async def on_tasks(event):
        try:
            state = load_state()
            tasks = state.get("tasks", {})
            if not tasks:
                await send_to_service(client, "📌 *Задачи*\n\n  (список пуст)")
                return
            tasks_sorted = sorted(
                tasks.values(),
                key=lambda e: e.get("timestamp", ""),
                reverse=True
            )
            lines = ["📌 *Найденные задачи:*\n"]
            for i, t in enumerate(tasks_sorted, start=1):
                lines.append(f"{i}. {t['task_summary'] or t['chat_name']}")
                lines.append(f"   Чат: {t['chat_name']}")
            await send_to_service(client, "\n".join(lines))
        except Exception as e:
            log.error("⚠️  /tasks: %s", e)

    @client.on(events.NewMessage(outgoing=True, pattern=r"^/taskdone\s+(\d+)$"))
    async def on_taskdone(event):
        try:
            index   = int(event.pattern_match.group(1))
            removed = [None]
            def _remove(s):
                removed[0] = state_remove_task_by_index(s, index)
            await modify_state(_remove)
            if removed[0]:
                await send_to_service(client, f"✅ Задача удалена: «{removed[0]}»")
            else:
                await send_to_service(client, f"❓ Задача #{index} не найдена")
        except Exception as e:
            log.error("⚠️  /taskdone: %s", e)

    @client.on(events.NewMessage(outgoing=True, pattern=r"^/stats$"))
    async def on_stats(event):
        try:
            state   = load_state()
            pending = state.get("pending", {})
            tasks   = state.get("tasks", {})
            top     = sorted(pending.values(), key=live_priority, reverse=True)[:5]
            top_txt = "\n".join(
                f"  • {e['name']}: {live_priority(e):.1f}" for e in top
            ) or "  (пусто)"
            await send_to_service(client,
                f"📊 *Статистика*\n"
                f"Pending    : {len(pending)}\n"
                f"Задачи     : {len(tasks)}\n"
                f"AI вызовов : {_ai_calls_count}\n"
                f"Кэш (хеши) : {len(_ai_cache)}\n"
                f"Обработано : {len(_processed_msgs)}\n"
                f"Burst      : {_burst.count()}/{BURST_LIMIT}\n\n"
                f"Топ-5:\n{top_txt}"
            )
        except Exception as e:
            log.error("⚠️  /stats: %s", e)

    @client.on(events.NewMessage(outgoing=True, pattern=r"^/clear$"))
    async def on_clear(event):
        try:
            count = [0]
            def _clear(s):
                count[0] = len(s["pending"])
                s["pending"] = {}
            await modify_state(_clear)
            await send_to_service(client, f"🗑 Очищено {count[0]} pending записей")
        except Exception as e:
            log.error("⚠️  /clear: %s", e)

    @client.on(events.NewMessage(outgoing=True, pattern=r"^/scan$"))
    async def on_scan_cmd(event):
        try:
            await send_to_service(client, "🔍 Запускаю ресканирование...")
            await run_scan(client, reason="ручной /scan")
            state = load_state()
            await send_to_service(client,
                f"✅ Скан завершён\n"
                f"Pending: {len(state['pending'])}\n"
                f"Задачи:  {len(state['tasks'])}")
        except Exception as e:
            log.error("⚠️  /scan: %s", e)


# ═══════════════════════════════════════════════════════════════════════════
# MAIN
# ═══════════════════════════════════════════════════════════════════════════

async def main() -> None:
    load_processed_msgs()
    load_task_notifications()

    async with TelegramClient(SESSION, API_ID, API_HASH) as client:
        global _my_id
        me     = await client.get_me()
        _my_id = me.id
        log.info("✅ Подключились как %s (id=%d)", me.first_name, _my_id)
        log.info("   USE_AI=%s | DRY_RUN=%s | MAX_AI=%d | RESCAN=%ds",
                 USE_AI, DRY_RUN, MAX_AI_CALLS_PER_RUN, RESCAN_INTERVAL)

        await init_service_chat(client)
        await send_to_service(client,
            "🤖 *Work Assistant*\n\n"
            "Я слежу за вашими задачами и автоматически присылаю новые поручения.\n\n"
            "📌 *Как закрыть задачу:*\n"
            "Ответьте на уведомление сообщением:\n\n"
            "`done 1`\n"
            "`done 2`\n"
            "`сделано 3`\n\n"
            "💡 Просто отвечайте на уведомления о задачах — остальное я сделаю сам.\n\n"
            "📊 Актуальный список задач всегда находится в Dashboard.\n\n"
            "Удачной работы 🚀"
        )

        await init_dashboard(client)
        setup_handlers(client)
        await run_scan(client, reason="начальный")

        bg_tasks = [
            asyncio.create_task(dashboard_loop(client), name="dashboard"),
            asyncio.create_task(rescan_loop(client),    name="rescan"),
        ]

        log.info("👂 Слушаю сообщения... (Ctrl+C для остановки)")
        log.info("   Команды: /stats /done /clear /scan /tasks /taskdone")
        log.info("   Закрытие задачи: ответьте 'done' на уведомление")

        try:
            await client.run_until_disconnected()
        except KeyboardInterrupt:
            pass
        finally:
            for task in bg_tasks:
                task.cancel()
            await asyncio.gather(*bg_tasks, return_exceptions=True)

            await flush_processed_msgs()

            try:
                if _dashboard_msg_id:
                    state   = load_state()
                    stopped = datetime.now().strftime("%H:%M:%S")
                    await client.edit_message(
                        _service_chat_id or "me",
                        _dashboard_msg_id,
                        f"📊 *Userbot остановлен* | {stopped}\n"
                        f"Pending: {len(state.get('pending', {}))} "
                        f"| Задачи: {len(state.get('tasks', {}))} "
                        f"| AI: {_ai_calls_count}",
                        parse_mode="md",
                    )
            except Exception:
                pass

            log.info("🛑 Остановлен | AI=%d | Pending=%d | Tasks=%d | Кэш=%d",
                     _ai_calls_count,
                     len(load_state().get("pending", {})),
                     len(load_state().get("tasks", {})),
                     len(_ai_cache))


if __name__ == "__main__":
    asyncio.run(main())