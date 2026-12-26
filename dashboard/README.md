
"""
Userbot  Telegram   Telethon + NVIDIA NIM ( fallback ).
Production-ready   Task Detection   .

:
           .
   state.json, tasks,      :
  chat_id, msg_id, chat_name, priority, timestamp, task_summary.
     preview     .

:
    pip install -r requirements.txt

  .env    (. .env.example).

:
    python userbot.py            #  
    python userbot.py --dry-run  #   state  

 (   ):
    /stats               
    /done <>             pending
    /clear                 pending
    /scan                 
    /tasks                
    /taskdone <>       

 :
     (reply)    : done / Done / DONE
     -: done 1 / done 2 /  3


PATCH NOTE (Postgres write-through):
  JSON- (state.json / processed_msgs.json / task_notifications.json)
            
       . ,   
    JSON,     (fire-and-forget)   
    Postgres  tg_db.py      , 
    (FastAPI)     .
   Postgres     ,    
     .     "JSON = ", 
    :        
   .



PATCH NOTE (Dashboard Actions     -):
  - (backend main.py)      
  "  X"     Postgres-
  tg_dashboard_actions,   tg_tasks  ( 
  save_state()      ,   state.json
  ).

  ,  userbot.py,    
  dashboard_commands_loop():   DASHBOARD_COMMANDS_POLL_INTERVAL
       Postgres (   
  Telegram API    ) ,    close_task,
       ,     /taskdone 
  state_remove_task_by_key()     
        (   ),
     .  ,   
  "done"-,      -, 
      ,   , 
    "  ".



PATCH NOTE (Remove Pending   pending  -):
    tg_dashboard_actions    
  action: 'remove_pending'. dashboard_commands_loop  action
  ('close_task' vs 'remove_pending')      
  remove_pending_from_dashboard()      state["pending"]
     modify_state(),     ,  
  / -  Telegram:    , 
  pending-  notification_msg_id (pending   
              Dashboard-
  ),        
  Dashboard-  ,   dashboard_loop,
    modify_state()  _state_changed.



PATCH NOTE (Archive       pending):
  tg_tasks/tg_pending     
  save_state()     ,   .  
    "   ",   ,   
     state["tasks"]/state["pending"] (dashboard-,
       reply "done"    single  batch, /taskdone,    
   on_outgoing  state_remove_chat),  fire-and-forget 
  tg_db.archive_task()/archive_pending()    " "
     append-only  tg_tasks_archive/
  tg_pending_archive.  Postgres       
  ,     _schedule_pg_sync,   .
   /clear        ,
    " ".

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
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional

from dotenv import load_dotenv
from openai import AsyncOpenAI
from telethon import TelegramClient, events
from telethon.errors import (
    FloodWaitError,
    MessageIdInvalidError,
    MessageNotModifiedError,
)
from telethon.tl.types import Channel, User

import tg_db  # PATCH: write-through   Postgres (    )

# 
# 
# 

load_dotenv()

API_ID   = int(os.environ["API_ID"])
API_HASH = os.environ["API_HASH"]
SESSION  = os.getenv("SESSION", "my_session")

# LLM   OpenAI-.  =  fallback.
# NVIDIA NIM (, tier-1)
NVIDIA_NIM_KEY    = os.getenv("NVIDIA_NIM_KEY", "")
NVIDIA_NIM_URL    = "https://integrate.api.nvidia.com/v1"
NVIDIA_MODEL_1    = os.getenv("NVIDIA_MODEL_1", "deepseek-ai/deepseek-v4-flash")
NVIDIA_MODEL_2    = os.getenv("NVIDIA_MODEL_2", "moonshotai/kimi-k2.6")
NVIDIA_MODEL_3    = os.getenv("NVIDIA_MODEL_3", "z-ai/glm-5.1")

# OpenRouter ( , tier-2)
OPENROUTER_KEY    = os.getenv("OPENROUTER_KEY", "")
OPENROUTER_URL    = "https://openrouter.ai/api/v1"
OPENROUTER_MODEL  = os.getenv("OPENROUTER_MODEL", "mistralai/mistral-7b-instruct:free")

# OpenAI (, tier-3, )
OPENAI_KEY        = os.getenv("OPENAI_KEY", "")
OPENAI_MODEL      = os.getenv("OPENAI_MODEL", "gpt-4o-mini")

USE_AI               = os.getenv("USE_AI", "false").lower() == "true"
DIALOGS_LIMIT        = int(os.getenv("DIALOGS_LIMIT", "200"))
MAX_AI_CALLS_PER_RUN = int(os.getenv("MAX_AI_CALLS_PER_RUN", "50"))
RESCAN_INTERVAL      = int(os.getenv("RESCAN_INTERVAL", "300"))

SERVICE_CHAT_TITLE   = os.getenv("SERVICE_CHAT_TITLE", " Work Assistant")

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
TASK_NOTIFICATIONS_FILE = "task_notifications.json"
DRY_RUN                 = "--dry-run" in sys.argv

#   :     +    
TASK_REMINDER_HOURS = int(os.getenv("TASK_REMINDER_HOURS", "48"))

# PATCH (Dashboard Actions):       
# -  Postgres.     ,   Telegram API 
#         Telegram.
DASHBOARD_COMMANDS_POLL_INTERVAL = int(os.getenv("DASHBOARD_COMMANDS_POLL_INTERVAL", "15"))


# 
# 
# 

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger("userbot")
if os.getenv("LOG_LEVEL", "").upper() == "DEBUG":
    log.setLevel(logging.DEBUG)


# 
# PATCH: Postgres write-through ( , JSON  )
# 

def _schedule_pg_sync(coro) -> None:
    """
     coroutine  ,    .
     Postgres    ,   ,
    JSON-      .
       write-through  state,   
     (tg_db.archive_task / tg_db.archive_pending).
    """
    async def _runner():
        try:
            await coro
        except Exception as e:
            log.warning("  Postgres sync failed ( , JSON ): %s", e)

    try:
        asyncio.create_task(_runner())
    except RuntimeError:
        #   event loop   
        log.debug("Postgres sync skipped: no running loop")


# 
# LLM 
# 

@dataclass
class LLMProvider:
    name: str
    client: AsyncOpenAI
    model: str


def _build_providers() -> list[LLMProvider]:
    """
      fallback    .
         .
    """
    providers: list[LLMProvider] = []

    if NVIDIA_NIM_KEY:
        nim_client = AsyncOpenAI(api_key=NVIDIA_NIM_KEY, base_url=NVIDIA_NIM_URL)
        for model in [NVIDIA_MODEL_1, NVIDIA_MODEL_2, NVIDIA_MODEL_3]:
            if model:
                providers.append(LLMProvider(
                    name=f"nvidia/{model.split('/')[-1][:20]}",
                    client=nim_client,
                    model=model,
                ))
        log.info(" NVIDIA NIM: %d  ", sum(1 for p in providers if "nvidia" in p.name))

    if OPENROUTER_KEY:
        providers.append(LLMProvider(
            name=f"openrouter/{OPENROUTER_MODEL.split('/')[-1][:20]}",
            client=AsyncOpenAI(api_key=OPENROUTER_KEY, base_url=OPENROUTER_URL),
            model=OPENROUTER_MODEL,
        ))
        log.info(" OpenRouter ")

    if OPENAI_KEY:
        providers.append(LLMProvider(
            name=f"openai/{OPENAI_MODEL}",
            client=AsyncOpenAI(api_key=OPENAI_KEY),
            model=OPENAI_MODEL,
        ))
        log.info(" OpenAI  (tier-last)")

    if not providers:
        log.warning("   LLM      mock_analyze")

    return providers


# 
# 
# 

# XML-     .
#  :  <message>  ,   .
OPENAI_PROMPT = """ ,     Telegram.

     <message>.
         .

<message>
{text}
</message>

   JSON   - :
{{
  "needs_reply": true/false,
  "priority": 1-5,
  "reason": " ",
  "is_task": true/false,
  "task_summary": "     "
}}

  needs_reply:
-   true
-   true
-      false
-   true

  is_task:
- ,     true
-   ,   true
-  , ,    true
- : " ", "", "", "", "", "", " "  true
-        false

 is_task = true   task_summary   ( 80 ).
 is_task = false  task_summary = ""."""

FALLBACK = {
    "needs_reply":  True,
    "priority":     3,
    "reason":       "fallback (  )",
    "is_task":      False,
    "task_summary": "",
}

JUNK_MESSAGES = {
    "", "ok", "", "", "", "", "", "",
    "+", "", "", "", "", "", "",
}

#    task_summary   prompt injection
_INJECTION_PATTERNS = re.compile(
    r"|ignore|system\s*prompt||override|jailbreak",
    re.IGNORECASE,
)

#   
# TODO:     ( @,   )
TEAMLEAD_USERNAME = "your_teamlead_username"


def check_mention_filter(text: str) -> bool:
    """
    ,       .
       AI/mock    .

    :
      -         True  (   )
      -         True  (  )
      -  ,     False ( -   )
    """
    mentions = re.findall(r'@(\w+)', text)
    if not mentions:
        return True
    return any(m.lower() == TEAMLEAD_USERNAME.lower() for m in mentions)


# 
#  
# 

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
        log.info(" Cooldown  %d: %.0f  %.0f", chat_id, cur, new)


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


#    
_cooldown        = AdaptiveCooldown()
_burst           = BurstController()

_ai_cache:        OrderedDict[str, dict] = OrderedDict()
_ai_calls_count:  int                    = 0

_processed_msgs: SafeBoundedSet  #   

_state_write_lock    = asyncio.Lock()
_processed_lock      = asyncio.Lock()
_scan_semaphore      = asyncio.Semaphore(MAX_BATCH_CONCURRENT)

_state_last_change:  float = 0.0
_state_changed       = asyncio.Event()

_state_cache:         Optional[dict] = None
_state_cache_time:    float          = 0.0

_service_chat_id:     Optional[int]  = None
_dashboard_msg_id:    Optional[int]  = None
_dashboard_prev_txt:  str            = ""
_last_ts_update:      float          = 0.0

_scan_in_progress:    bool           = False
_my_id:               Optional[int]  = None

_llm_providers: list[LLMProvider] = []

# task_notifications: str(notification_msg_id)  str(task_key)
_task_notifications:  dict[str, str]        = {}
# batch_notifications: str(notification_msg_id)  list[str(task_key)]
_batch_notifications: dict[str, list[str]]  = {}

_sent_reminders: set[str] = set()

_notif_lock = asyncio.Lock()
# 


# 
# TASK NOTIFICATIONS
# 

def load_task_notifications() -> None:
    global _task_notifications, _batch_notifications, _sent_reminders
    if not Path(TASK_NOTIFICATIONS_FILE).exists():
        return
    try:
        data = json.loads(Path(TASK_NOTIFICATIONS_FILE).read_text(encoding="utf-8"))
        if not isinstance(data, dict):
            return

        if "single" in data:
            _task_notifications  = {k: v for k, v in data.get("single", {}).items() if v}
            _batch_notifications = {k: v for k, v in data.get("batch", {}).items()
                                                if isinstance(v, list) and v}
        else:
            migrated: dict[str, str] = {}
            for k, v in data.items():
                if isinstance(v, dict):
                    migrated[k] = v.get("task_key", "")
                elif isinstance(v, str):
                    migrated[k] = v
            _task_notifications = {k: v for k, v in migrated.items() if v}

        raw_reminders = data.get("reminders_sent", [])
        if isinstance(raw_reminders, list):
            _sent_reminders = set(raw_reminders)

        log.info("  %d single + %d batch notifications + %d reminders",
                         len(_task_notifications), len(_batch_notifications), len(_sent_reminders))
    except Exception as e:
        log.error("     %s: %s", TASK_NOTIFICATIONS_FILE, e)


def _save_task_notifications_sync() -> None:
    if DRY_RUN:
        return
    tmp = TASK_NOTIFICATIONS_FILE + ".tmp"
    try:
        data = {
            "single":         _task_notifications,
            "batch":          _batch_notifications,
            "reminders_sent": list(_sent_reminders),
        }
        Path(tmp).write_text(
            json.dumps(data, ensure_ascii=False, indent=2),
            encoding="utf-8",
        )
        Path(tmp).replace(TASK_NOTIFICATIONS_FILE)
    except OSError as e:
        log.error("     task_notifications: %s", e)
        Path(tmp).unlink(missing_ok=True)
        return  # PATCH:    JSON     Postgres

    # PATCH: write-through  Postgres  fire-and-forget, JSON   
    _schedule_pg_sync(tg_db.save_task_notifications(
        _task_notifications, _batch_notifications, _sent_reminders
    ))


async def register_task_notification(notification_msg_id: int, task_key: str) -> None:
    async with _notif_lock:
        _task_notifications[str(notification_msg_id)] = task_key
        _save_task_notifications_sync()
    log.info(" Notification: msg=%d  task=%s", notification_msg_id, task_key)


async def remove_task_notification(notification_msg_id: int) -> None:
    async with _notif_lock:
        _task_notifications.pop(str(notification_msg_id), None)
        _save_task_notifications_sync()


# 
#  
# 

def load_processed_msgs() -> None:
    if Path(PROCESSED_MSG_FILE).exists():
        try:
            data = json.loads(Path(PROCESSED_MSG_FILE).read_text(encoding="utf-8"))
            if isinstance(data, list):
                _processed_msgs.load_from_list(data)
            log.info("  %d processed msgs", len(_processed_msgs))
        except Exception as e:
            log.error("     %s: %s", PROCESSED_MSG_FILE, e)


async def flush_