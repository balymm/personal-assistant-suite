"""
slack_assistant.py — главный файл персонального Slack-ассистента.

Зависимости:
    pip install slack-sdk httpx python-dotenv asyncpg
"""

import asyncio
import logging
import os
import re
from datetime import datetime, timezone, timedelta
from typing import Literal

from dotenv import load_dotenv
from slack_sdk import WebClient
from slack_sdk.errors import SlackApiError

import db as st
import llm

load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%H:%M:%S",
)
logger = logging.getLogger(__name__)

USER_TOKEN = os.getenv("SLACK_USER_TOKEN", "")
BOT_TOKEN = os.getenv("SLACK_BOT_TOKEN", "")
MY_USER_ID = os.getenv("MY_SLACK_USER_ID", "")
ASSISTANT_CHANNEL = os.getenv("ASSISTANT_CHANNEL_ID", "")
POLL_INTERVAL = int(os.getenv("POLL_INTERVAL", "300"))
IGNORE_BEFORE_DAYS = int(os.getenv("IGNORE_BEFORE_DAYS", "30"))
DISPLAY_TZ_OFFSET = int(os.getenv("DISPLAY_TZ_OFFSET", "5"))
EOD_HOUR_START = int(os.getenv("EOD_DIGEST_HOUR_START", "17"))
EOD_HOUR_END   = int(os.getenv("EOD_DIGEST_HOUR_END",   "19"))
STALE_TASK_HOURS = 48
INITIAL_HISTORY_LIMIT = 50
CLOSE_REACTION_EMOJI = os.getenv("CLOSE_REACTION_EMOJI", "white_check_mark")

# Если задано — опрашиваем только эти каналы (имена или id, через запятую).
# Пусто = опрашиваем все каналы, в которых состоит пользователь (как раньше).
_allowed_raw = os.getenv("ALLOWED_CHANNELS", "").strip()
ALLOWED_CHANNELS: set[str] = {c.strip() for c in _allowed_raw.split(",") if c.strip()} if _allowed_raw else set()

# Не отправляем больше N сообщений за один вызов LLM — иначе при всплеске
# активности в канале промпт может разрастись до неконтролируемого размера.
MAX_LLM_BATCH = int(os.getenv("MAX_LLM_BATCH", "25"))

# Лимиты для EOD-дайджеста — иначе при большом числе активных каналов
# в LLM улетит несколько тысяч сообщений за раз.
EOD_MAX_MESSAGES_PER_CHANNEL = int(os.getenv("EOD_MAX_MESSAGES_PER_CHANNEL", "40"))
EOD_MAX_TOTAL_MESSAGES = int(os.getenv("EOD_MAX_TOTAL_MESSAGES", "400"))

# ФИКС (30.06.2026, "треды не читались"): максимум тредов на один poll-цикл,
# чтобы при канале с сотнями тредов не уйти в сотни API-вызовов за раз.
MAX_THREADS_PER_POLL = int(os.getenv("MAX_THREADS_PER_POLL", "50"))

user_client = WebClient(token=USER_TOKEN)
bot_client = WebClient(token=BOT_TOKEN)

_user_cache: dict[str, str] = {}


def get_user_name(user_id: str) -> str:
    if user_id in _user_cache:
        return _user_cache[user_id]
    try:
        r = user_client.users_info(user=user_id)
        user = r["user"]
        profile = user.get("profile", {}) or {}
        # ФИКС (24.06.2026): не у всех пользователей имя дублируется на
        # верхний уровень user-объекта (real_name/display_name могут
        # быть None) — у части аккаунтов оно есть только внутри
        # user.profile. Без этого fallback такие пользователи резолвились
        # в свой собственный user_id вместо имени (баг с "Daria Maksiuta",
        # показывавшейся как голый U03KE7J9E74 в заголовках задач, хотя
        # у других людей типа "Иван Иванов" верхний уровень был
        # заполнен и резолв работал нормально).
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
    except Exception:
        return user_id


def get_my_name() -> str:
    return get_user_name(MY_USER_ID)


# ФИКС (23.06.2026, сессия "иероглифы вместо имён"): резолв <@USERID> в
# реальное имя. Slack-клиент обычно резолвит такие маркеры сам при
# отображении, но текст, который видит бот/LLM и сохраняет как title,
# содержит маркер как есть — поэтому заголовки задач показывали сырые
# <@U03KE7J9E74> вместо имени человека. Резолвим до того, как текст
# попадает в LLM или используется как title в heuristic-фоллбеке.
_MENTION_RE = re.compile(r"<@([A-Z0-9]+)>")


def resolve_mentions(text: str) -> str:
    """Заменяет все <@USERID> в тексте на реальное имя через get_user_name().
    Использует тот же кэш _user_cache, что и enrich_message — повторные
    упоминания одного человека почти бесплатны после первого резолва."""
    if not text or "<@" not in text:
        return text

    def _replace(m: re.Match) -> str:
        user_id = m.group(1)
        name = get_user_name(user_id)
        return f"@{name}"

    return _MENTION_RE.sub(_replace, text)


# ---------------------------------------------------------------------------
# ЭВРИСТИКИ
# ---------------------------------------------------------------------------

TASK_PATTERNS_RU = [
    r"\bможешь\b", r"\bсделай\b", r"\bнадо\b", r"\bнужно\b",
    r"\bпосмотри\b", r"\bпроверь\b", r"\bподготовь\b", r"\bпришли\b",
    r"\bотправь(те)?\b",
    r"\bответь\b", r"\bуточни\b", r"\bне забудь\b", r"\bвернись\b",
    r"\bя займусь\b", r"\bя проверю\b", r"\bя вернусь\b", r"\bя пришлю\b",
    r"\bсозвонимся\b", r"\bзвонок\b", r"\bмитинг\b", r"\bвстреча\b",
]

TASK_PATTERNS_EN = [
    r"\bcan you\b", r"\bcould you\b", r"\bplease\b", r"\bneeds to\b",
    r"\bshould\b", r"\bdon\'t forget\b", r"\bremember to\b",
    r"\bi\'ll check\b", r"\bi\'ll get back\b", r"\blet me know\b",
    r"\bfollow up\b", r"\baction item\b", r"\btodo\b",
]

DEADLINE_PATTERNS = [
    r"\bдо пятницы\b", r"\bдо понедельника\b", r"\bдо вторника\b",
    r"\bдо среды\b", r"\bдо четверга\b", r"\bдо субботы\b", r"\bдо воскресенья\b",
    r"\bдо вечера\b", r"\bдо конца дня\b", r"\bсегодня до\b",
    r"\bдедлайн\b", r"\bdeadline\b", r"\bby friday\b", r"\bby monday\b",
    r"\bзавтра\b", r"\btomorrow\b", r"\bследующей неделе\b", r"\bnext week\b",
    r"\bрелиз\b", r"\brelease\b",
    r"\bдеплой\b.{0,30}(срочно|сегодня|завтра|сломал|упал|проблем)",
    r"\bdeploy\b.{0,30}(urgent|today|tomorrow|broke|failed)",
]

QUESTION_PATTERNS = [
    r"\?\s*$",
    r"\bкто\b.{0,30}\?", r"\bкогда\b.{0,30}\?",
    r"\bкак\b.{0,30}\?", r"\bчто\b.{0,30}\?",
    r"\bwho\b.{0,30}\?", r"\bwhen\b.{0,30}\?",
    r"\bhow\b.{0,30}\?", r"\bwhat\b.{0,30}\?",
]

DECISION_PATTERNS = [
    r"\bрешили\b", r"\bдоговорились\b", r"\bбудем\b.{0,20}\bиспользовать\b",
    r"\bпереносим\b", r"\bотменяем\b", r"\bделаем через\b",
    r"\bwe decided\b", r"\bwe agreed\b", r"\bwe\'ll use\b", r"\bgoing with\b",
]

RISK_PATTERNS = [
    r"\bклиент недоволен\b", r"\bклиент злится\b", r"\bрискуем\b",
    r"\bможет сломаться\b", r"\bоткат\b", r"\brollback\b",
    r"\bпроблема\b", r"\bкритично\b", r"\bcritical\b", r"\burgent\b",
    r"\bзаблокировано\b", r"\bblocked\b", r"\bвниманием\b",
]

ADDRESSED_TO_ME_PATTERNS = [
    r"\bты\b.{0,40}(сделай|проверь|пришли|посмотри|подготовь|ответь|уточни|можешь|напиши)",
    r"\bтебе\b.{0,30}(нужно|надо|стоит|задача|поручение)",
    r"\bтебя\b.{0,30}(прошу|попрошу|хочу попросить)",
    r"\bпожалуйста\b.{0,60}(проверь|сделай|пришли|посмотри|подготовь|напиши|ответь)",
    r"(проверь|сделай|пришли|посмотри|подготовь|напиши|ответь).{0,30}\bпожалуйста\b",
    r"\bcan you\b", r"\bcould you\b",
    r"\bplease\b.{0,40}(do|check|send|prepare|review|confirm|write|look)",
    r"\bi need you\b", r"\bi want you\b", r"\bwould you\b",
]

RHETORICAL_PATTERNS = [
    r"^(а\s+)?(как|что|где|почему|зачем|правда что|это)\b.{0,80}\?$",
    r"^(правильно понимаю|я правильно|верно что|то есть)\b",
    r"^(как я понял|насколько я понял|если я правильно понял|получается)\b",
    r"\b(учитывает|считает|работает|понимает|видит|читает|делает)\?$",
    r"^(а\s+)?(бот|он|это|система)\b.{0,60}(учитывает|делает|видит|читает)\?",
    r"^(интересно|любопытно|вопрос)\b",
    r"^(а\s+)?бот\b",
    r"выписывает задачи",
    r"учитывает\??\s*$",
    r"^(как я понял|я так понимаю|получается что)\b",
    r"^обычно\b",
    r"^по идее\b",
    r"^(а\s+)?(он|это|система|бот)\b.{0,60}(учитывает|делает|видит|читает|выписывает)\?",
]

# --- социальные/smalltalk сообщения без action item ---
SMALLTALK_PATTERNS = [
    # Приветствия
    r"^(привет|хай|хей|hello|hi|hey|добрый день|доброе утро|добрый вечер|здравствуй(те)?)\b",
    # "рада/рад видеть тебя тут" и похожее
    r"^(рада|рад)\b.{0,40}(видеть|познакомиться|тебя здесь|что ты здесь|тут|здесь)",
    r"\b(рада|рад) видеть\b",
    # Светская болтовня
    r"^(как дела|как ты|как жизнь|как сам|как сама|как у тебя)\b",
    r"^(всё хорошо|всё окей|всё ок|норм|нормально)\b",
    r"^(удачи|успехов|пока|до свидания|bye|cya|увидимся|до встречи)\b",
    # Короткие позитивные реакции без контекста
    r"^(ого|вау|wow|круто|классно|здорово|молодец|умница|красавчик|красавица)[\s!.]*$",
    r"^(жаль|жалко|сочувствую|sorry to hear|oh no)[\s!.]*$",
    # Онбординговые фразы
    r"^(добро пожаловать|welcome)\b",
    r"^(рада|рад) (быть|стать) частью\b",
    r"^(рада|рад) (здесь|тут)\b",
]

SKIP_EXACT = {
    "ок", "окей", "ok", "okay", "👍", "👌", "✅", "+", "++", "lgtm",
    "понял", "понятно", "спасибо", "thanks", "thank you", "thx",
    "хорошо", "отлично", "супер", "noted", "got it", "sounds good",
}

ClassLabel = Literal["SKIP", "MAYBE", "FORCE"]


def classify_message(text: str, is_mentioned: bool, sender_id: str, is_dm: bool = False) -> ClassLabel:
    label = _classify_message_impl(text, is_mentioned, sender_id, is_dm)
    preview = text.strip().replace("\n", " ")[:80]
    logger.debug(f"classify: {label} is_dm={is_dm} mentioned={is_mentioned} | {preview!r}")
    return label


def _classify_message_impl(text: str, is_mentioned: bool, sender_id: str, is_dm: bool = False) -> ClassLabel:
    clean = text.strip().lower()

    if len(clean) < 10:
        return "SKIP"
    if clean in SKIP_EXACT:
        return "SKIP"
    if sender_id.startswith("B") or "bot" in sender_id.lower():
        return "SKIP"

    # Smalltalk отсекаем ДО проверки is_mentioned — даже если тебя упомянули
    # в "привет @user рада тебя видеть" это всё равно не задача
    if any(re.search(p, clean) for p in SMALLTALK_PATTERNS):
        return "SKIP"

    if is_mentioned:
        return "FORCE"

    if not is_dm:
        return "SKIP"

    # --- DM: строгая логика ---

    if any(re.search(p, clean) for p in RHETORICAL_PATTERNS):
        return "SKIP"

    all_task_patterns = TASK_PATTERNS_RU + TASK_PATTERNS_EN
    task_hits = sum(1 for p in all_task_patterns if re.search(p, clean))
    deadline_hits = sum(1 for p in DEADLINE_PATTERNS if re.search(p, clean))
    decision_hits = sum(1 for p in DECISION_PATTERNS if re.search(p, clean))
    risk_hits = sum(1 for p in RISK_PATTERNS if re.search(p, clean))
    addressed_hits = sum(1 for p in ADDRESSED_TO_ME_PATTERNS if re.search(p, clean))
    question_hits = sum(1 for p in QUESTION_PATTERNS if re.search(p, clean))

    action_hits = task_hits + deadline_hits + decision_hits + risk_hits

    is_pure_question = bool(re.search(r'\?\s*$', clean))
    if is_pure_question and task_hits == 0 and addressed_hits == 0:
        return "SKIP"

    if addressed_hits >= 1 and task_hits >= 1:
        return "FORCE"
    if task_hits >= 1 and deadline_hits >= 1:
        return "FORCE"
    if (decision_hits >= 1 or risk_hits >= 1) and task_hits >= 1:
        return "FORCE"
    if action_hits >= 3:
        return "FORCE"

    if action_hits >= 1:
        impersonal_info = bool(
            re.search(r"^(обычно|как правило|в целом|просто|по идее)\b", clean) or
            re.search(r"\b(обычно|как правило)\b.{0,20}(нужно|надо)\b", clean)
        )
        if impersonal_info:
            return "SKIP"
        return "MAYBE"

    if question_hits >= 1 and len(clean) > 30:
        return "MAYBE"

    return "SKIP"


def detect_completion_signals(text: str) -> bool:
    patterns = [
        r"\bсделал\b", r"\bисправил\b", r"\bготово\b", r"\bвыполнено\b",
        r"\bзакрыл\b", r"\bзакрыто\b", r"\bотправил\b", r"\bпроверил\b",
        r"\bзапустил\b", r"\bзадеплоил\b", r"\bзамержил\b",
        r"\bdone\b", r"\bfixed\b", r"\bcompleted\b", r"\bmerged\b",
        r"\bdeployed\b", r"\bclosed\b", r"\bshipped\b", r"\bresolve[d]?\b",
    ]
    return any(re.search(p, text.lower()) for p in patterns)


# ---------------------------------------------------------------------------
# Чтение Slack
# ---------------------------------------------------------------------------

def get_my_channels() -> list[dict]:
    channels = []
    cursor = None
    while True:
        try:
            r = user_client.conversations_list(
                types="public_channel,private_channel,im,mpim",
                exclude_archived=True,
                limit=200,
                cursor=cursor,
            )
            for ch in r["channels"]:
                is_dm = bool(ch.get("is_im") or ch.get("is_mpim"))
                if ch.get("is_member") or is_dm:
                    if ch.get("is_im") and ch.get("user"):
                        name = f"dm-{get_user_name(ch['user'])}"
                    else:
                        name = ch.get("name") or ch["id"]

                    # Если задан allowlist — пропускаем всё, что в него не входит.
                    # DM всегда проходят (это разговоры с конкретными людьми,
                    # а не каналы, которые могут неконтролируемо разрастаться).
                    if ALLOWED_CHANNELS and not is_dm:
                        if ch["id"] not in ALLOWED_CHANNELS and name not in ALLOWED_CHANNELS:
                            continue

                    channels.append({"id": ch["id"], "name": name, "is_dm": is_dm})
            cursor = r.get("response_metadata", {}).get("next_cursor")
            if not cursor:
                break
        except SlackApiError as e:
            logger.error(f"Failed to list channels: {e}")
            break
    dm_count = sum(1 for c in channels if c.get("is_dm"))
    logger.info(f"Found {len(channels)} channels ({dm_count} DMs)")
    return channels


def get_new_messages(channel_id: str, oldest_ts: str | None) -> list[dict]:
    """
    Читает новые сообщения из канала (conversations_history).
    Треды подтягиваются отдельно в get_thread_replies() — здесь возвращаем
    только корневые сообщения.
    """
    messages = []
    try:
        kwargs: dict = {"channel": channel_id, "limit": 100}
        if oldest_ts:
            kwargs["oldest"] = oldest_ts
        else:
            kwargs["limit"] = INITIAL_HISTORY_LIMIT

        r = user_client.conversations_history(**kwargs)
        messages = r.get("messages", [])
        messages = list(reversed(messages))
        messages = [m for m in messages if m.get("type") == "message" and not m.get("subtype")]

        if not oldest_ts:
            cutoff = (datetime.now(timezone.utc) - timedelta(days=IGNORE_BEFORE_DAYS)).timestamp()
            before = len(messages)
            messages = [m for m in messages if float(m.get("ts", 0)) >= cutoff]
            if before != len(messages):
                logger.info(f"Filtered out {before - len(messages)} old messages")

    except SlackApiError as e:
        if "not_in_channel" not in str(e):
            logger.error(f"Error reading channel {channel_id}: {e}")

    return messages


def get_thread_replies(channel_id: str, thread_ts: str, oldest_ts: str | None) -> list[dict]:
    """
    ФИКС (30.06.2026, "треды не читались"):
    conversations_history возвращает только корневые сообщения канала.
    Ответы внутри треда доступны исключительно через conversations_replies.
    Без этого вызова бот не видел упоминания (@тимлид) и вопросы,
    написанные в ответах на чужое сообщение (как в случае Петр Петров
    → @teamlead с 3 replies).

    Параметр oldest_ts — курсор канала; берём только ответы новее него,
    чтобы не переобрабатывать старые сообщения треда при каждом poll-цикле.
    Первое сообщение в replies — это само корневое, пропускаем его [1:].
    """
    replies = []
    try:
        kwargs: dict = {
            "channel": channel_id,
            "ts": thread_ts,
            "limit": 100,
        }
        if oldest_ts:
            kwargs["oldest"] = oldest_ts

        r = user_client.conversations_replies(**kwargs)
        all_replies = r.get("messages", [])

        # Первое сообщение в replies — всегда само корневое, уже есть в history
        if all_replies:
            all_replies = all_replies[1:]

        replies = [
            m for m in all_replies
            if m.get("type") == "message" and not m.get("subtype") and not m.get("bot_id")
        ]

    except SlackApiError as e:
        err_str = str(e)
        if "thread_not_found" not in err_str and "not_in_channel" not in err_str:
            logger.warning(f"Error reading thread {thread_ts} in {channel_id}: {e}")

    return replies


def enrich_message(msg: dict) -> dict:
    user_id = msg.get("user", "")
    msg["sender_name"] = get_user_name(user_id) if user_id else "Unknown"
    # ФИКС (23.06.2026): резолвим <@USERID> упоминания внутри текста
    # сообщения в реальные имена. enrich_message — единственная точка,
    # через которую сообщения проходят и в LLM-батч (flush_candidates),
    # и в EOD-дайджест (_collect_today_messages), поэтому фикс здесь
    # покрывает оба пути.
    if msg.get("text"):
        msg["text"] = resolve_mentions(msg["text"])
    return msg


# ---------------------------------------------------------------------------
# Уведомления
# ---------------------------------------------------------------------------

def notify(text: str) -> str | None:
    """Постит сообщение в #work-assistant, возвращает ts (для реакций)."""
    if not ASSISTANT_CHANNEL or not BOT_TOKEN:
        logger.info(f"[NOTIFICATION] {text}")
        return None
    try:
        r = bot_client.chat_postMessage(channel=ASSISTANT_CHANNEL, text=text, mrkdwn=True)
        return r.get("ts")
    except SlackApiError as e:
        logger.error(f"Failed to send notification: {e}")
        return None


def local_now_str() -> str:
    local = datetime.now(timezone.utc) + timedelta(hours=DISPLAY_TZ_OFFSET)
    return local.strftime("%d.%m %H:%M") + f" (UTC+{DISPLAY_TZ_OFFSET})"


# ---------------------------------------------------------------------------
# Дашборд
# ---------------------------------------------------------------------------

def update_dashboard(app_state: dict, channels_map: dict[str, str]) -> None:
    if not ASSISTANT_CHANNEL or not BOT_TOKEN:
        return

    open_tasks = st.get_open_entities(app_state, "task")
    open_questions = st.get_open_entities(app_state, "question")
    open_reminders = st.get_open_entities(app_state, "reminder")

    lines = [f"*📊 Дашборд · обновлено {local_now_str()}*\n"]

    if open_tasks:
        lines.append(f"*Задачи ({len(open_tasks)}):*")
        for t in open_tasks[:15]:
            ch = channels_map.get(t["channel_id"], "?")
            status = "🔍" if t["status"] == "probably_done" else "📋"
            due = f" _{t['due_text']}_" if t.get("due_text") else ""
            lines.append(f"   {status} {t['title']}{due} _#{ch}_ `{t['id']}`")
    else:
        lines.append("_Открытых задач нет_ ✅")

    if open_questions:
        lines.append(f"\n*Открытые вопросы ({len(open_questions)}):*")
        for q in open_questions[:5]:
            ch = channels_map.get(q["channel_id"], "?")
            lines.append(f"   ❓ {q['title']} _#{ch}_")

    if open_reminders:
        lines.append(f"\n*Напоминания ({len(open_reminders)}):*")
        for r in open_reminders[:5]:
            ch = channels_map.get(r["channel_id"], "?")
            due = f" _{r['due_text']}_" if r.get("due_text") else ""
            lines.append(f"   🔔 {r['title']}{due} _#{ch}_")

    lines.append("\n_Закрыть задачу: ✅ на её уведомление_")

    text = "\n".join(lines)
    dashboard_ts = st.get_dashboard_ts(app_state)

    try:
        if dashboard_ts:
            bot_client.chat_update(channel=ASSISTANT_CHANNEL, ts=dashboard_ts, text=text, mrkdwn=True)
        else:
            r = bot_client.chat_postMessage(channel=ASSISTANT_CHANNEL, text=text, mrkdwn=True)
            st.set_dashboard_ts(app_state, r["ts"])
    except SlackApiError as e:
        logger.error(f"Failed to update dashboard: {e}")
        if "message_not_found" in str(e):
            st.set_dashboard_ts(app_state, None)


def format_entity_notification(entity: dict, channel_name: str) -> str:
    icons = {"task": "📋", "question": "❓", "decision": "✅", "risk": "⚠️", "reminder": "🔔"}
    icon = icons.get(entity["type"], "•")
    due = f" _(до: {entity['due_text']})_" if entity.get("due_text") else ""
    source = entity.get("source_text", "")[:100]
    by = "эвристика" if entity.get("extracted_by") == "heuristic" else "AI"
    return (
        f"{icon} *{entity['title']}*{due}\n"
        f"   └ канал: #{channel_name} · {by}\n"
        f"   └ _\"{source}\"_\n"
        f"   └ Закрыть: ✅ на это сообщение · ID: `{entity['id']}`"
    )


def format_stale_reminder(entity: dict, channel_name: str, hours: int) -> str:
    return (
        f"⏰ *Задача висит {hours}ч*\n"
        f"   {entity['title']}\n"
        f"   └ #{channel_name}\n"
        f"   └ _\"{entity.get('source_text', '')[:80]}\"_\n"
        f"   └ Закрыть: ✅ на это сообщение · ID: `{entity['id']}`"
    )


def format_probably_done(entity: dict, channel_name: str) -> str:
    return (
        f"🔍 *Возможно задача выполнена*\n"
        f"   {entity['title']}\n"
        f"   └ #{channel_name}\n"
        f"   └ Закрыть: ✅ · Оставить: `keep {entity['id']}`"
    )


# ---------------------------------------------------------------------------
# Закрытие по реакции — ФИКС: используем user_client
# ---------------------------------------------------------------------------

def _has_close_reaction(reactions: list[dict]) -> bool:
    return any(
        reac.get("name") == CLOSE_REACTION_EMOJI and MY_USER_ID in reac.get("users", [])
        for reac in reactions
    )


def _resend_entity_notification(app_state: dict, entity: dict, channel_name: str) -> None:
    """Переотправляет уведомление по сущности и обновляет её notify_ts."""
    if entity["status"] == "probably_done":
        ts = notify(format_probably_done(entity, channel_name))
    else:
        ts = notify(format_entity_notification(entity, channel_name))
    if ts:
        st.set_notify_ts(app_state, entity["id"], ts)


async def check_reactions(app_state: dict) -> None:
    if not ASSISTANT_CHANNEL:
        return

    candidates = [e for e in st.get_open_entities(app_state) if e.get("notify_ts")]
    if not candidates:
        return

    for entity in candidates:
        ts = entity["notify_ts"]
        try:
            # ФИКС: user_client вместо bot_client — видит реакции поставленные тобой
            r = user_client.reactions_get(channel=ASSISTANT_CHANNEL, timestamp=ts)
        except SlackApiError as e:
            if "message_not_found" in str(e):
                st.set_notify_ts(app_state, entity["id"], None)
            else:
                logger.warning(f"reactions_get failed for {entity['id']}: {e}")
            continue

        reactions = r.get("message", {}).get("reactions", [])
        if _has_close_reaction(reactions):
            st.close_entity(app_state, entity["id"], reason="reaction")
            notify(f"✅ Закрыто по реакции: *{entity['title']}*")
            logger.info(f"Closed {entity['id']} via reaction")
            await st.save(app_state)


# ---------------------------------------------------------------------------
# Закрытие с веб-дашборда — очередь slack_dashboard_actions
# ---------------------------------------------------------------------------

async def handle_dashboard_actions(app_state: dict) -> None:
    try:
        actions = await st.fetch_pending_slack_actions()
    except Exception as e:
        logger.exception(f"fetch_pending_slack_actions failed: {e}")
        return

    if not actions:
        return

    for action in actions:
        action_id = action["id"]
        entity_id = action["entity_id"]

        if action["action"] != "close_entity":
            logger.warning(f"Unknown slack dashboard action {action['action']!r} (id={action_id})")
            await st.mark_slack_action_failed(action_id, f"unknown action: {action['action']}")
            continue

        entity = app_state["entities"].get(entity_id)
        if entity is None:
            await st.mark_slack_action_failed(action_id, "entity not found in app_state")
            continue

        if entity["status"] == "closed":
            await st.mark_slack_action_done(action_id)
            continue

        try:
            st.close_entity(app_state, entity_id, reason="dashboard")
            notify(f"✅ Закрыто с дашборда: *{entity['title']}*")
            logger.info(f"Closed {entity_id} via dashboard")
            await st.mark_slack_action_done(action_id)
        except Exception as e:
            logger.exception(f"Failed to close {entity_id} from dashboard: {e}")
            await st.mark_slack_action_failed(action_id, str(e))


async def recover_orphaned_entities(app_state: dict, channels_map: dict[str, str]) -> None:
    """
    Открытые сущности без notify_ts (уведомление удалено, не отправилось,
    либо это probably_done/question/decision/risk, которых не касается
    check_stale_tasks) не имеют пути к закрытию по реакции.
    Переотправляем уведомление, чтобы вернуть им notify_ts.
    """
    orphaned = [e for e in st.get_open_entities(app_state) if not e.get("notify_ts")]
    if not orphaned:
        return
    for entity in orphaned:
        channel_name = channels_map.get(entity["channel_id"], entity["channel_id"])
        _resend_entity_notification(app_state, entity, channel_name)
        if entity.get("notify_ts"):
            logger.info(f"Recovered orphaned entity {entity['id']} ({entity['type']}, {entity['status']})")


# ---------------------------------------------------------------------------
# Автозакрытие по сигналам в треде
# ---------------------------------------------------------------------------

def check_auto_completion(app_state: dict, entity: dict, new_messages: list[dict]) -> bool:
    if entity["status"] != "open":
        return False
    for msg in new_messages:
        if msg.get("user") == MY_USER_ID and detect_completion_signals(msg.get("text", "")):
            st.mark_probably_done(app_state, entity["id"])
            return True
    return False


# ---------------------------------------------------------------------------
# Основной цикл
# ---------------------------------------------------------------------------

_candidate_buffer: dict[str, list[dict]] = {}


def buffer_candidate(channel_id: str, channel_name: str, msg: dict, label: ClassLabel, is_dm: bool = False) -> None:
    if channel_id not in _candidate_buffer:
        _candidate_buffer[channel_id] = []
    _candidate_buffer[channel_id].append({"msg": msg, "channel_name": channel_name, "label": label, "is_dm": is_dm})


async def flush_candidates(app_state: dict) -> None:
    my_name = get_my_name()
    total_new_entities = 0
    total_skipped_dupes = 0

    for channel_id, candidates in _candidate_buffer.items():
        if not candidates:
            continue

        force_count = sum(1 for c in candidates if c["label"] == "FORCE")
        maybe_count = sum(1 for c in candidates if c["label"] == "MAYBE")

        to_analyze = [
            c for c in candidates
            if c["label"] == "FORCE" or
            (c["label"] == "MAYBE" and (c.get("is_dm") or force_count > 0 or maybe_count >= 5))
        ]

        if not to_analyze:
            continue

        channel_name = to_analyze[0]["channel_name"]

        for chunk_start in range(0, len(to_analyze), MAX_LLM_BATCH):
            chunk = to_analyze[chunk_start:chunk_start + MAX_LLM_BATCH]
            messages_for_llm = [enrich_message(c["msg"]) for c in chunk]

            logger.info(f"Sending {len(messages_for_llm)} candidates to LLM (#{channel_name})")
            extracted = await llm.analyze_batch(messages_for_llm, my_name, my_user_id=MY_USER_ID)

            if extracted is None:
                # LLM недоступен — heuristic fallback только для FORCE
                logger.info("LLM unavailable, heuristic fallback for FORCE candidates")
                for c in chunk:
                    if c["label"] != "FORCE":
                        continue
                    msg = c["msg"]
                    text = resolve_mentions(msg.get("text", ""))

                    # Не создаём задачи из smalltalk даже в fallback
                    if any(re.search(p, text.lower()) for p in SMALLTALK_PATTERNS):
                        logger.info(f"Heuristic fallback: skipping smalltalk: {text[:60]!r}")
                        continue

                    title = text[:80].split("\n")[0].strip()
                    if not title:
                        continue

                    thread_ts = msg.get("thread_ts") or msg.get("ts")

                    existing = st.find_similar_open_entity(
                        app_state, "task", title, channel_id, thread_ts
                    )
                    if existing:
                        logger.info(f"Skip duplicate task (similar to {existing['id']}): {title[:50]!r}")
                        total_skipped_dupes += 1
                        continue

                    entity = st.add_entity(
                        app_state, entity_type="task", title=title,
                        channel_id=channel_id,
                        thread_ts=thread_ts,
                        message_ts=msg.get("ts", ""), message_text=text,
                        requester_id=msg.get("user"), extracted_by="heuristic",
                    )
                    ts = notify(format_entity_notification(entity, channel_name))
                    if ts:
                        st.set_notify_ts(app_state, entity["id"], ts)
                    total_new_entities += 1

            elif extracted:
                for entity_data in extracted:
                    source_msg = entity_data.get("source_message", messages_for_llm[0])
                    thread_ts = source_msg.get("thread_ts") or source_msg.get("ts")

                    entity_data["title"] = resolve_mentions(entity_data["title"])

                    existing = st.find_similar_open_entity(
                        app_state, entity_data["type"], entity_data["title"], channel_id, thread_ts
                    )
                    if existing:
                        logger.info(
                            f"Skip duplicate {entity_data['type']} (similar to {existing['id']}): "
                            f"{entity_data['title'][:50]!r}"
                        )
                        total_skipped_dupes += 1
                        continue

                    entity = st.add_entity(
                        app_state, entity_type=entity_data["type"], title=entity_data["title"],
                        channel_id=channel_id, thread_ts=thread_ts,
                        message_ts=source_msg.get("ts", ""), message_text=source_msg.get("text", ""),
                        requester_id=source_msg.get("user"), due_text=entity_data.get("due_text"),
                        extracted_by="llm",
                    )
                    ts = notify(format_entity_notification(entity, channel_name))
                    if ts:
                        st.set_notify_ts(app_state, entity["id"], ts)
                    total_new_entities += 1

            else:
                logger.info(f"LLM found nothing notable in {len(chunk)} candidates (#{channel_name})")

    _candidate_buffer.clear()
    if total_new_entities > 0:
        logger.info(f"Extracted {total_new_entities} new entities")
    if total_skipped_dupes > 0:
        logger.info(f"Skipped {total_skipped_dupes} duplicate entities")


def _process_single_message(
    app_state: dict,
    msg: dict,
    channel_id: str,
    channel_name: str,
    is_dm: bool,
    from_thread: bool = False,
) -> None:
    """
    Общая логика обработки одного сообщения (и из history, и из replies).
    Вынесена отдельно, чтобы не дублировать код между основным потоком
    и тредовым.

    Параметр from_thread=True используется только для отладочного логирования.
    """
    ts = msg.get("ts", "")
    text = msg.get("text", "")
    user_id = msg.get("user", "")

    if not ts:
        return

    # Сообщения от бота — пропускаем всегда
    if msg.get("bot_id"):
        return

    # Сообщения от самого тимлида — проверяем автозакрытие в треде
    if user_id == MY_USER_ID:
        thread_ts = msg.get("thread_ts")
        if thread_ts:
            for entity in st.get_open_entities(app_state, "task"):
                if entity.get("thread_ts") == thread_ts:
                    if check_auto_completion(app_state, entity, [msg]):
                        ch_name = app_state["channels"].get(channel_id, {}).get("name", channel_name)
                        pd_ts = notify(format_probably_done(entity, ch_name))
                        if pd_ts:
                            st.set_notify_ts(app_state, entity["id"], pd_ts)
        return

    # ФИКС (30.06.2026): is_mentioned проверяем по сырому MY_USER_ID в тексте.
    # Slack-маркер упоминания выглядит как <@U03KE7J9E74> — MY_USER_ID (без <>@)
    # будет подстрокой этого маркера, поэтому простой `in` работает корректно.
    is_mentioned = MY_USER_ID in text

    label = classify_message(text, is_mentioned, user_id, is_dm=is_dm)
    if label == "SKIP":
        return

    if from_thread:
        logger.debug(f"Thread reply candidate: label={label} mentioned={is_mentioned} | {text[:60]!r}")

    buffer_candidate(channel_id, channel_name, msg, label, is_dm=is_dm)


async def process_channel(app_state: dict, channel: dict) -> None:
    """
    ФИКС (30.06.2026, "треды не читались"):

    Slack API разделяет сообщения на два уровня:
      - conversations_history  → корневые сообщения канала/DM
      - conversations_replies  → ответы внутри треда

    Раньше бот читал только history и полностью пропускал треды.
    Это означало, что если человек написал @тимлид в ответе на чужое
    сообщение (как Петр Петров → @teamlead, "3 replies"),
    бот это упоминание вообще не видел.

    Новый порядок:
    1. Читаем history — корневые сообщения.
    2. Для каждого корневого сообщения с reply_count > 0 подгружаем
       replies отдельным вызовом conversations_replies.
    3. Все сообщения (и корневые, и из тредов) пропускаем через
       _process_single_message → classify_message → buffer_candidate.
    4. Лимит MAX_THREADS_PER_POLL защищает от взрыва API-вызовов
       в каналах с сотнями активных тредов.
    """
    channel_id = channel["id"]
    channel_name = channel["name"]
    is_dm = bool(channel.get("is_dm"))

    oldest_ts = st.get_cursor(app_state, channel_id)
    messages = get_new_messages(channel_id, oldest_ts)
    if not messages:
        return

    logger.info(f"#{channel_name}: {len(messages)} new root messages")
    latest_ts = None
    threads_fetched = 0

    for msg in messages:
        ts = msg.get("ts", "")
        if not ts:
            continue
        if latest_ts is None or ts > latest_ts:
            latest_ts = ts

        # Обрабатываем само корневое сообщение
        _process_single_message(app_state, msg, channel_id, channel_name, is_dm, from_thread=False)

        # ФИКС: подгружаем ответы в треде, если они есть и лимит не исчерпан
        reply_count = msg.get("reply_count", 0)
        if reply_count > 0 and threads_fetched < MAX_THREADS_PER_POLL:
            thread_ts = msg.get("ts")  # у корневого ts == thread_ts
            replies = get_thread_replies(channel_id, thread_ts, oldest_ts)
            threads_fetched += 1

            if replies:
                logger.info(
                    f"#{channel_name} thread {thread_ts}: {len(replies)} new replies "
                    f"(root had {reply_count} total)"
                )

            for reply in replies:
                # Обновляем latest_ts если ответ свежее всех корневых
                reply_ts = reply.get("ts", "")
                if reply_ts and (latest_ts is None or reply_ts > latest_ts):
                    latest_ts = reply_ts

                _process_single_message(
                    app_state, reply, channel_id, channel_name, is_dm, from_thread=True
                )

                # Обновляем статистику треда
                reply_user = reply.get("user", "")
                t = st.get_thread(app_state, channel_id, thread_ts)
                if t is None:
                    st.upsert_thread(app_state, channel_id, thread_ts, message_count=1)
                else:
                    st.upsert_thread(
                        app_state, channel_id, thread_ts,
                        message_count=t.get("message_count", 0) + 1,
                        my_reply_count=t.get("my_reply_count", 0) + (1 if reply_user == MY_USER_ID else 0),
                    )

        elif reply_count > 0 and threads_fetched >= MAX_THREADS_PER_POLL:
            logger.debug(
                f"#{channel_name}: skipping thread {msg.get('ts')} "
                f"(MAX_THREADS_PER_POLL={MAX_THREADS_PER_POLL} reached)"
            )

    if threads_fetched > 0:
        logger.info(f"#{channel_name}: fetched replies from {threads_fetched} threads")

    if latest_ts:
        st.set_cursor(app_state, channel_id, latest_ts)
    st.upsert_channel(app_state, channel_id, name=channel_name)
    st.increment_channel_messages(app_state, channel_id, len(messages))


async def check_stale_tasks(app_state: dict, channels_map: dict[str, str]) -> None:
    stale = st.get_stale_entities(app_state, hours=STALE_TASK_HOURS)
    for entity in stale:
        if entity.get("reminded_at"):
            last_reminded = datetime.fromisoformat(entity["reminded_at"])
            if datetime.now(timezone.utc) - last_reminded < timedelta(hours=24):
                continue
        channel_name = channels_map.get(entity["channel_id"], entity["channel_id"])
        created = datetime.fromisoformat(entity["created_at"])
        hours_old = int((datetime.now(timezone.utc) - created).total_seconds() // 3600)
        ts = notify(format_stale_reminder(entity, channel_name, hours_old))
        if ts:
            st.set_notify_ts(app_state, entity["id"], ts)
        entity["reminded_at"] = datetime.now(timezone.utc).isoformat()
        entity["reminder_count"] = entity.get("reminder_count", 0) + 1


# ---------------------------------------------------------------------------
# Команды
# ---------------------------------------------------------------------------

def _clean_arg(raw: str) -> str:
    result = re.sub(r'<([^|>]+)(?:\|[^>]*)?>',  r'\1', raw)
    result = re.sub(r'[<>`\'"«»/\\]', '', result)
    return result.strip()


async def handle_commands(app_state: dict, channels_map: dict[str, str]) -> None:
    if not ASSISTANT_CHANNEL:
        return

    commands_cursor = st.get_commands_cursor(app_state)
    try:
        kwargs: dict = {"channel": ASSISTANT_CHANNEL, "limit": 20}
        if commands_cursor:
            kwargs["oldest"] = commands_cursor

        try:
            r = user_client.conversations_history(**kwargs)
        except SlackApiError as e:
            logger.warning(f"user_client failed, trying bot_client: {e}")
            r = bot_client.conversations_history(**kwargs)

        messages = list(reversed(r.get("messages", [])))

        for msg in messages:
            ts = msg.get("ts", "")
            user_id = msg.get("user", "")
            raw_text = msg.get("text", "").strip()

            logger.info(f"[CMD SCAN] user={user_id!r} MY={MY_USER_ID!r} match={user_id == MY_USER_ID} text={raw_text[:60]!r}")

            if ts:
                st.set_commands_cursor(app_state, ts)

            if user_id != MY_USER_ID:
                continue

            clean_text = raw_text.lstrip("/").strip()
            clean_text = re.sub(r'<([^|>]+)(?:\|[^>]*)?>',  r'\1', clean_text)
            text = clean_text.lower().strip()
            parts = text.split()
            if not parts:
                continue

            cmd = parts[0]

            # done / close — поддержка нескольких ID: done id1 id2 id3
            if cmd in ("done", "close", "закрыть", "готово") and len(parts) > 1:
                args = [_clean_arg(p) for p in parts[1:]]
                closed, not_found = [], []
                for arg in args:
                    if arg in app_state["entities"]:
                        entity = app_state["entities"][arg]
                        if entity["status"] != "closed":
                            st.close_entity(app_state, arg, reason="manual")
                            closed.append(entity["title"])
                    else:
                        matches = [eid for eid in app_state["entities"] if eid.startswith(arg) or arg in eid]
                        if len(matches) == 1:
                            entity = app_state["entities"][matches[0]]
                            if entity["status"] != "closed":
                                st.close_entity(app_state, matches[0], reason="manual")
                                closed.append(entity["title"])
                        else:
                            not_found.append(arg)

                if closed:
                    notify("*Закрыто:*\n" + "\n".join(f"   ✅ {t}" for t in closed))
                    update_dashboard(app_state, channels_map)
                    await st.save(app_state)
                if not_found:
                    recent = [f"`{e['id']}`" for e in st.get_open_entities(app_state)[:5]]
                    hint = "Открытые: " + ", ".join(recent) if recent else "Открытых задач нет."
                    notify(f"❓ Не нашла: {', '.join(not_found)}\n{hint}")

            elif cmd in ("keep", "оставить") and len(parts) > 1:
                arg = _clean_arg(parts[1])
                if arg in app_state["entities"]:
                    app_state["entities"][arg]["status"] = "open"
                    app_state["entities"][arg]["updated_at"] = datetime.now(timezone.utc).isoformat()
                    notify(f"📋 Оставила открытой: *{app_state['entities'][arg]['title']}*")
                    update_dashboard(app_state, channels_map)
                    await st.save(app_state)
                else:
                    notify(f"❓ Не нашла задачу с ID `{arg}`")

            elif cmd in ("list", "список", "задачи"):
                arg = _clean_arg(parts[1]) if len(parts) > 1 else ""
                filter_type = {"task": "task", "tasks": "task", "задачи": "task",
                               "question": "question", "questions": "question", "вопросы": "question",
                               "reminder": "reminder", "reminders": "reminder", "напоминания": "reminder"}.get(arg)
                entities = st.get_open_entities(app_state, filter_type)
                if not entities:
                    notify("📭 Открытых элементов нет")
                else:
                    icons = {"task": "📋", "question": "❓", "decision": "✅", "risk": "⚠️", "reminder": "🔔"}
                    lines = [f"*Открытые элементы ({len(entities)}):*\n"]
                    for e in entities[:15]:
                        icon = icons.get(e["type"], "•")
                        ch = channels_map.get(e["channel_id"], "?")
                        s = " 🔍" if e["status"] == "probably_done" else ""
                        lines.append(f"{icon}{s} {e['title']} _#{ch}_ `{e['id']}`")
                    notify("\n".join(lines))

            elif cmd in ("help", "помощь", "?"):
                notify(
                    "*Как закрыть задачу:*\n"
                    f"• Поставь ✅ на уведомление о задаче\n"
                    "• `done ID` или `done ID1 ID2 ID3`\n\n"
                    "*Другие команды:*\n"
                    "`keep ID` — оставить открытой\n"
                    "`list` — все открытые\n"
                    "`help` — эта подсказка"
                )

    except SlackApiError as e:
        logger.warning(f"Error reading commands: {e}")


# ---------------------------------------------------------------------------
# Дайджесты
# ---------------------------------------------------------------------------

def send_morning_digest(app_state: dict, channels_map: dict[str, str]) -> None:
    open_tasks = st.get_open_entities(app_state, "task")
    open_questions = st.get_open_entities(app_state, "question")
    open_reminders = st.get_open_entities(app_state, "reminder")
    if not (open_tasks or open_questions or open_reminders):
        return

    lines = ["*📊 Дайджест открытых элементов:*\n"]
    if open_tasks:
        lines.append(f"*Задачи ({len(open_tasks)}):*")
        for t in open_tasks[:10]:
            ch = channels_map.get(t["channel_id"], "?")
            status = "🔍" if t["status"] == "probably_done" else "📋"
            lines.append(f"   {status} {t['title']} _#{ch}_ `{t['id']}`")
    if open_questions:
        lines.append(f"\n*Открытые вопросы ({len(open_questions)}):*")
        for q in open_questions[:5]:
            ch = channels_map.get(q["channel_id"], "?")
            lines.append(f"   ❓ {q['title']} _#{ch}_")
    if open_reminders:
        lines.append(f"\n*Напоминания ({len(open_reminders)}):*")
        for r in open_reminders[:5]:
            ch = channels_map.get(r["channel_id"], "?")
            due = f" _{r['due_text']}_" if r.get("due_text") else ""
            lines.append(f"   🔔 {r['title']}{due} _#{ch}_")
    notify("\n".join(lines))


def _collect_today_messages(channels: list[dict]) -> list[dict]:
    """
    Читает сообщения за сегодня (с 00:00 локального времени) из всех каналов.
    Фильтрует ботов, системные и пустые сообщения.
    Возвращает список {"name", "messages", "msg_count"} для каждого канала
    где было хотя бы одно сообщение.

    ФИКС (30.06.2026): теперь также читает ответы в тредах через
    conversations_replies — иначе EOD-дайджест пропускал всю активность,
    происходившую внутри тредов за день.
    """
    local_now = datetime.now(timezone.utc) + timedelta(hours=DISPLAY_TZ_OFFSET)
    day_start_local = local_now.replace(hour=0, minute=0, second=0, microsecond=0)
    day_start_utc = day_start_local - timedelta(hours=DISPLAY_TZ_OFFSET)
    oldest_ts = str(day_start_utc.timestamp())

    result = []
    for ch in channels:
        channel_id = ch["id"]
        channel_name = ch["name"]

        # ФИКС: не тащим в EOD-дайджест собственные сообщения бота из
        # служебного ASSISTANT_CHANNEL (дашборд/нотификации) — это не
        # переписка тимлида, а лог самого бота.
        if channel_id == ASSISTANT_CHANNEL:
            continue

        try:
            r = user_client.conversations_history(
                channel=channel_id,
                oldest=oldest_ts,
                limit=100,
            )
            raw = r.get("messages", [])

            # Только обычные сообщения, не боты, не системные, не пустые
            root_msgs = [
                m for m in raw
                if m.get("type") == "message"
                and not m.get("subtype")
                and not m.get("bot_id")
                and m.get("text", "").strip()
            ]

            if not root_msgs:
                continue

            # Хронологический порядок
            root_msgs = list(reversed(root_msgs))

            # ФИКС (30.06.2026): подтягиваем ответы из тредов для EOD
            all_msgs = []
            threads_done = 0
            for msg in root_msgs:
                all_msgs.append(msg)
                if msg.get("reply_count", 0) > 0 and threads_done < MAX_THREADS_PER_POLL:
                    thread_replies = get_thread_replies(channel_id, msg["ts"], oldest_ts)
                    all_msgs.extend(thread_replies)
                    threads_done += 1

            # Обогащаем именами
            enriched = [enrich_message(m) for m in all_msgs]

            # Кэп на канал — оставляем самые свежие сообщения
            total_in_channel = len(enriched)
            if total_in_channel > EOD_MAX_MESSAGES_PER_CHANNEL:
                enriched = enriched[-EOD_MAX_MESSAGES_PER_CHANNEL:]
                logger.info(
                    f"EOD: #{channel_name} capped {total_in_channel} -> {len(enriched)} messages"
                )

            result.append({
                "name": channel_name,
                "messages": enriched,
                "msg_count": len(enriched),
            })

        except SlackApiError as e:
            logger.warning(f"EOD: failed to read #{channel_name}: {e}")

    # Общий кэп по всем каналам — режем самые многословные каналы,
    # пока не уложимся в лимит (сохраняя самые свежие сообщения в каждом).
    total_msgs = sum(c["msg_count"] for c in result)
    while total_msgs > EOD_MAX_TOTAL_MESSAGES and result:
        biggest = max(result, key=lambda c: c["msg_count"])
        if biggest["msg_count"] <= 1:
            break
        cut = max(1, biggest["msg_count"] // 4)
        biggest["messages"] = biggest["messages"][cut:]
        biggest["msg_count"] = len(biggest["messages"])
        total_msgs = sum(c["msg_count"] for c in result)
    result = [c for c in result if c["msg_count"] > 0]

    total_msgs = sum(c["msg_count"] for c in result)
    logger.info(f"EOD: collected {total_msgs} messages from {len(result)} active channels")
    return result


async def send_eod_digest(app_state: dict, channels: list[dict]) -> None:
    """Собирает сообщения за сегодня, вызывает LLM и постит вечерний дайджест."""
    my_name = get_my_name()
    local_now = datetime.now(timezone.utc) + timedelta(hours=DISPLAY_TZ_OFFSET)
    today = local_now.strftime("%d.%m.%Y")

    channel_summaries = _collect_today_messages(channels)
    if not channel_summaries:
        logger.info("EOD digest: no activity today, skipping")
        return

    open_entities = st.get_open_entities(app_state)

    total = sum(c["msg_count"] for c in channel_summaries)
    logger.info(f"EOD digest: sending {total} messages from {len(channel_summaries)} channels to LLM")

    digest = await llm.summarize_eod(channel_summaries, open_entities, my_name, today)

    if not digest:
        logger.warning("EOD digest: LLM unavailable, skipping")
        return

    if not digest.get("has_content"):
        logger.info("EOD digest: LLM found nothing substantial today, skipping")
        return

    lines = [f"*🌙 Итоги дня · {today}*\n"]

    if digest.get("summary"):
        lines.append(digest["summary"])

    if digest.get("decisions"):
        lines.append("\n*Решения:*")
        for d in digest["decisions"]:
            lines.append(f"   ✅ {d}")

    if digest.get("risks"):
        lines.append("\n*Риски / блокеры:*")
        for r in digest["risks"]:
            lines.append(f"   ⚠️ {r}")

    if digest.get("tomorrow"):
        lines.append("\n*На завтра:*")
        for t in digest["tomorrow"]:
            lines.append(f"   🔔 {t}")

    open_tasks = [e for e in open_entities if e["type"] == "task"]
    if open_tasks:
        lines.append(f"\n_Открытых задач: {len(open_tasks)}_")

    notify("\n".join(lines))
    logger.info("EOD digest sent")


# ---------------------------------------------------------------------------
# Главный цикл
# ---------------------------------------------------------------------------

async def run_poll_cycle(app_state: dict) -> dict[str, str]:
    channels = get_my_channels()
    channels_map = {ch["id"]: ch["name"] for ch in channels}

    for ch in channels:
        if ch["id"] not in app_state["channels"]:
            st.upsert_channel(app_state, ch["id"], name=ch["name"])

    await handle_commands(app_state, channels_map)

    try:
        await handle_dashboard_actions(app_state)
    except Exception as e:
        logger.exception(f"handle_dashboard_actions failed: {e}")

    await st.save(app_state)  # сохраняем cursor команд сразу

    for channel in channels:
        # ФИКС: не опрашиваем сам служебный канал бота (ASSISTANT_CHANNEL)
        # как источник кандидатов на задачи — туда бот пишет дашборд и
        # уведомления, это не переписка тимлида с кем-то, а собственный
        # вывод бота. Раньше это вызывало зацикливание: бот читал свои же
        # сообщения о дашборде и извлекал из них фейковые "задачи".
        if channel["id"] == ASSISTANT_CHANNEL:
            continue
        try:
            await process_channel(app_state, channel)
        except Exception as e:
            logger.error(f"Error processing #{channel['name']}: {e}")

    try:
        await flush_candidates(app_state)
    except Exception as e:
        logger.exception(f"flush_candidates failed: {e}")

    try:
        await check_stale_tasks(app_state, channels_map)
    except Exception as e:
        logger.exception(f"check_stale_tasks failed: {e}")

    try:
        await check_reactions(app_state)
    except Exception as e:
        logger.exception(f"check_reactions failed: {e}")

    try:
        await recover_orphaned_entities(app_state, channels_map)
    except Exception as e:
        logger.exception(f"recover_orphaned_entities failed: {e}")

    try:
        update_dashboard(app_state, channels_map)
    except Exception as e:
        logger.exception(f"update_dashboard failed: {e}")

    app_state["meta"]["last_poll"] = datetime.now(timezone.utc).isoformat()
    return channels_map


async def main() -> None:
    logger.info("🚀 Slack Work Assistant starting...")

    if not USER_TOKEN or not USER_TOKEN.startswith("xoxp"):
        logger.error("SLACK_USER_TOKEN not set or invalid (must start with xoxp-)")
        return

    try:
        r = user_client.auth_test()
        logger.info(f"Authenticated as: {r['user']} (workspace: {r['team']})")
    except SlackApiError as e:
        logger.error(f"Auth failed: {e}")
        return

    app_state = await st.load()
    is_first_run = app_state["meta"].get("last_poll") is None
    poll_count = 0
    eod_sent_date: str | None = None

    while True:
        try:
            logger.info(f"--- Poll #{poll_count + 1} ---")
            channels_map = await run_poll_cycle(app_state)
            await st.save(app_state)

            if is_first_run and poll_count == 0:
                send_morning_digest(app_state, channels_map)
                is_first_run = False

            # EOD дайджест — один раз в день в заданное окно локального времени
            local_now = datetime.now(timezone.utc) + timedelta(hours=DISPLAY_TZ_OFFSET)
            today_date = local_now.strftime("%Y-%m-%d")
            if EOD_HOUR_START <= local_now.hour < EOD_HOUR_END and eod_sent_date != today_date:
                try:
                    channels_list = get_my_channels()
                    await send_eod_digest(app_state, channels_list)
                    eod_sent_date = today_date
                except Exception as e:
                    logger.exception(f"send_eod_digest failed: {e}")

            poll_count += 1
            logger.info(f"Poll done. Next in {POLL_INTERVAL}s.")

        except KeyboardInterrupt:
            logger.info("Stopping...")
            await st.save(app_state)
            await st.close_pool()
            break
        except Exception as e:
            logger.exception(f"Unexpected error in poll cycle: {e}")

        await asyncio.sleep(POLL_INTERVAL)


if __name__ == "__main__":
    asyncio.run(main())