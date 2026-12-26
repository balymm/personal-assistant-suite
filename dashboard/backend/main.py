"""
main.py — backend дашборда задач.

Один файл, без отдельных models.py/db.py — специально, чтобы было удобно
целиком копировать в чат с AI и просить пофиксить/доработать.

Что делает:
  - Подключается к той же Postgres-базе assistant_db, что и telegram-бот
    и slack-бот (читает те же креды из .env: PGHOST/PGPORT/PGDATABASE/
    PGUSER/PGPASSWORD).
  - Отдаёт GET /api/tasks → { "telegram": [...], "slack": [...] }
      telegram: из tg_tasks, сортировка по live_priority DESC (см. ниже)
      slack:    из entities WHERE type='task' AND status != 'closed',
                сортировка по created_at DESC. JOIN с channels по
                channel_id, чтобы отдавать человекочитаемое имя канала
                (channel_name) вместо сырого Slack ID.
  - Отдаёт GET /api/pending → список "висящих" Telegram-сообщений из
    tg_pending (вопросы/просьбы, ожидающие твоего ответа — НЕ то же самое,
    что задачи; pending обычно закрывается само, когда ты отвечаешь в
    чате — см. ниже про remove-эндпоинт, который добавляет к этому
    ещё один осознанный путь закрытия, с дашборда).
  - Отдаёт POST /api/tasks/{task_key}/close — ставит в очередь команду
    "закрыть задачу" для Telegram-бота (НЕ удаляет из tg_tasks напрямую,
    см. комментарий у enqueue_close_task в tg_db.py — бот сам разбирает
    очередь в своём dashboard_commands_loop). Только для telegram-задач;
    для Slack — отдельный эндпоинт POST /api/slack/{entity_id}/close
    ниже, с собственной очередью.
  - Отдаёт POST /api/pending/{pending_key}/remove — ставит в очередь
    команду "убрать pending" для Telegram-бота. Полный аналог
    /api/tasks/{task_key}/close по архитектуре (см. докстринг у самого
    эндпоинта ниже). ПОДТВЕРЖДЕНО РАБОЧИМ END-TO-END в проде.
  - НОВОЕ: Отдаёт POST /api/slack/{entity_id}/close — ставит в очередь
    команду "закрыть сущность" для Slack-бота. Похоже на close_task() по
    идее (очередь команд, не прямой UPDATE), но пишет в ОТДЕЛЬНУЮ
    таблицу slack_dashboard_actions (не tg_dashboard_actions) и
    применяется заметно медленнее — в течение ~5 минут (один poll-цикл
    Slack-бота), не ~15-30с, как у Telegram (см. докстринг у самого
    эндпоинта).
  - Отдаёт GET /api/archive → { "tasks": [...], "pending": [...] }
    — append-only журнал того, что было закрыто/убрано и когда (читает
    tg_tasks_archive / tg_pending_archive). Это ЧИСТО READ-ONLY эндпоинт:
    он не пишет вообще ничего, просто отдаёт историю, накопленную ботом
    через tg_db.archive_task()/archive_pending() в момент закрытия записи
    (см. PATCH NOTE Archive в userbot.py/tg_db.py).
  - Читает БД и пишет ТОЛЬКО в tg_dashboard_actions / slack_dashboard_actions
    (очереди команд) — никогда не пишет/не удаляет напрямую в
    tg_tasks/tg_pending/entities/tg_tasks_archive/tg_pending_archive.
  - CORS открыт для localhost (фронт на Vite, обычно localhost:5173) и
    для прод-фронта на Vercel.

Установка:
    pip install -r requirements.txt

Запуск:
    uvicorn main:app --reload --port 8000

Открыть API напрямую можно в браузере (только GET-эндпоинты):
    http://localhost:8000/api/tasks
    http://localhost:8000/api/pending
    http://localhost:8000/api/archive

POST /api/slack/{entity_id}/close (как и /api/tasks/.../close,
/api/pending/.../remove) не открыть в браузере GET-ом — нужен curl/
Postman/фронт.
"""

import os
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional

import asyncpg
from dotenv import load_dotenv
from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel

BASE_DIR = Path(__file__).resolve().parent
load_dotenv(BASE_DIR / ".env")

app = FastAPI(title="Tasks Dashboard API")

# Разрешаем фронту на localhost стучаться сюда без CORS-ошибок.
# Если фронт будет на другом порту/хосте — добавь его в список.
app.add_middleware(
    CORSMiddleware,
    allow_origins=[
        "http://localhost:5173",
        "http://127.0.0.1:5173",
        "http://localhost:3000",
        "http://127.0.0.1:3000",
        "https://assistant-three-mu.vercel.app",
    ],
    allow_methods=["*"],
    allow_headers=["*"],
)

_pool: Optional[asyncpg.Pool] = None


def db_config() -> dict:
    ssl_mode = os.getenv("PGSSLMODE")
    return {
        "host": os.getenv("PGHOST", "127.0.0.1"),
        "port": int(os.getenv("PGPORT", "5432")),
        "database": os.getenv("PGDATABASE", "assistant_db"),
        "user": os.getenv("PGUSER"),
        "password": os.getenv("PGPASSWORD"),
        "ssl": ssl_mode if ssl_mode else None,
        "command_timeout": 10,
    }


async def get_pool() -> asyncpg.Pool:
    global _pool
    if _pool is None:
        _pool = await asyncpg.create_pool(
            **db_config(),
            min_size=1,
            max_size=5,
            max_inactive_connection_lifetime=30,
        )
    return _pool


async def reset_pool() -> None:
    global _pool
    pool = _pool
    _pool = None
    if pool is not None:
        await pool.close()


@app.on_event("shutdown")
async def shutdown():
    await reset_pool()


# ─────────────────────────────────────────────────────────────────────────
# live_priority / aged_priority — перенесено из userbot.py
#
# В самом боте Telegram-дашборд (в служебном чате) никогда не сортирует
# по сырому полю priority из БД — он использует "живой" приоритет,
# который штрафует/бонусит исходное значение по тому, сколько времени
# прошло с момента сообщения (aged_priority), плюс лёгкий де-бонус по
# возрасту самой задачи (live_priority). Раньше backend сортировал
# только по сырому priority DESC — это давало другую картину, чем то,
# что видно в самом Telegram-дашборде бота. Теперь веб-дашборд считает
# то же самое "живое" значение на каждый запрос, так что сортировка и
# цветовые индикаторы (🔴🟡⚪) совпадают с тем, что видит бот.
#
# Логика скопирована как есть из userbot.py (aged_priority/live_priority/
# _get_priority_circle), без изменений в формулах.
# ─────────────────────────────────────────────────────────────────────────

def aged_priority(base_priority: float, hours_ago: float) -> float:
    if hours_ago <= 2:
        return base_priority + hours_ago * 0.5
    elif hours_ago <= 24:
        return base_priority + 1.0
    else:
        penalty = min((hours_ago - 24) / 48, 2.0)
        return base_priority + 1.0 - penalty


def _hours_ago(dt: Optional[datetime]) -> float:
    if dt is None:
        return 0.0
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return (datetime.now(timezone.utc) - dt).total_seconds() / 3600


def live_priority_from_row(base_priority: float, created_at: Optional[datetime]) -> float:
    """
    Эквивалент live_priority() из userbot.py, но принимает значения из
    БД напрямую (там entry — dict с ISO-строками timestamp/priority;
    здесь — distinct поля из asyncpg Record).
    """
    hours_old = _hours_ago(created_at)
    base = max(1.0, min(5.0, base_priority - min(hours_old / 4, 3.0)))
    return aged_priority(base, hours_old)


def priority_label(value: float) -> str:
    """Тот же порог, что и _get_priority_circle в userbot.py: 🔴/🟡/⚪."""
    if value >= 5:
        return "urgent"
    elif value >= 3:
        return "medium"
    else:
        return "low"


# ─────────────────────────────────────────────────────────────────────────
# Модели ответа (для автогенерации /docs и валидации)
# ─────────────────────────────────────────────────────────────────────────

class TelegramTask(BaseModel):
    id: str            # "{chat_id}_{msg_id}"
    source: str = "telegram"
    title: str         # task_summary
    chat_name: str
    priority: float           # сырое значение из БД (как было)
    live_priority: float      # "живой" приоритет с учётом возраста
    urgency: str               # "urgent" / "medium" / "low"
    created_at: Optional[str]
    msg_date: Optional[str]


class TelegramPending(BaseModel):
    """Записи из tg_pending — сообщения, ожидающие ответа.
    Раньше это был чисто read-only список (pending закрывается сам, когда
    отвечаешь в чате). Теперь дашборд умеет ставить в очередь команду на
    удаление через /api/pending/{pending_key}/remove — это осознанное
    расширение, а не оверрайд старого правила (см. докстринг у
    remove_pending ниже)."""
    id: str
    source: str = "telegram"
    name: str
    priority: float
    live_priority: float
    urgency: str
    reason: Optional[str]
    needs_reply: bool
    created_at: Optional[str]
    msg_date: Optional[str]


class SlackTask(BaseModel):
    id: str
    source: str = "slack"
    title: str
    channel_id: str
    # Человекочитаемое имя канала из таблицы channels (JOIN по
    # channel_id). Может быть None, если для этого channel_id ещё нет
    # записи в channels — в этом случае фронт сам решает, что показать.
    channel_name: Optional[str]
    entity_type: str   # task/question/decision/risk/reminder
    status: str        # open/probably_done/closed
    created_at: Optional[str]
    due_text: Optional[str]


class TasksResponse(BaseModel):
    telegram: list[TelegramTask]
    slack: list[SlackTask]
    fetched_at: str


class PendingResponse(BaseModel):
    pending: list[TelegramPending]
    fetched_at: str


class CloseTaskResponse(BaseModel):
    task_key: str
    queued: bool
    action_id: Optional[int]
    message: str


class RemovePendingResponse(BaseModel):
    """Ответ на POST /api/pending/{pending_key}/remove.
    Форма 1:1 с CloseTaskResponse, поле названо pending_key вместо
    task_key только для читаемости на стороне фронта — в самой БД это
    та же колонка task_key в tg_dashboard_actions (см. докстринг
    enqueue_remove_pending в tg_db.py про переиспользование колонки)."""
    pending_key: str
    queued: bool
    action_id: Optional[int]
    message: str


class CloseSlackEntityResponse(BaseModel):
    """Ответ на POST /api/slack/{entity_id}/close.

    Форма аналогична CloseTaskResponse/RemovePendingResponse, но это
    ОТДЕЛЬНАЯ очередь (slack_dashboard_actions, не tg_dashboard_actions) —
    см. докстринг у close_slack_entity() ниже про то, почему Slack нужна
    своя таблица, а не переиспользование Telegram-очереди."""
    entity_id: str
    queued: bool
    action_id: Optional[int]
    message: str


class ArchivedTask(BaseModel):
    """Одна строка из tg_tasks_archive — закрытая задача."""
    key: str
    chat_name: Optional[str]
    task_summary: Optional[str]
    priority: Optional[float]
    created_at: Optional[str]
    closed_at: Optional[str]
    closed_via: str


class ArchivedPending(BaseModel):
    """Одна строка из tg_pending_archive — убранный pending."""
    key: str
    name: Optional[str]
    reason: Optional[str]
    priority: Optional[float]
    created_at: Optional[str]
    removed_at: Optional[str]
    removed_via: str


class ArchivedSlackEntity(BaseModel):
    """
    Закрытая Slack-сущность (entities WHERE status='closed').

    В отличие от Telegram, тут НЕТ отдельной append-only таблицы архива —
    закрытые сущности в Slack никогда не удаляются из entities (db.py
    save() делает INSERT ON CONFLICT DO UPDATE, не DELETE+INSERT, как
    tg_db.py save_state() для Telegram). Поэтому архив для Slack — это
    просто фильтр по существующим данным, без миграций и без изменений
    в db.py/slack_assistant.py.
    """
    id: str
    title: str
    channel_id: str
    channel_name: Optional[str]
    entity_type: str        # task/question/decision/risk/reminder
    created_at: Optional[str]
    closed_at: Optional[str]
    close_reason: Optional[str]   # 'manual' / 'reaction' — аналог closed_via у Telegram


class ArchiveResponse(BaseModel):
    tasks: list[ArchivedTask]
    pending: list[ArchivedPending]
    slack: list[ArchivedSlackEntity]
    fetched_at: str


# ─────────────────────────────────────────────────────────────────────────
# Эндпоинты
# ─────────────────────────────────────────────────────────────────────────

@app.get("/api/tasks", response_model=TasksResponse)
async def get_tasks(entity_type: str = "task"):
    """
    Возвращает все активные задачи из обоих источников.

    Query-параметр entity_type позволяет фронту переключать фильтр
    по типу slack-сущности (task/question/decision/risk/reminder).
    По умолчанию — только настоящие задачи (type='task').

    ВАЖНО: не путает Telegram pending и tasks — pending отдельный
    эндпоинт GET /api/pending (см. ниже). Этот эндпоинт отдаёт только
    подтверждённые задачи из tg_tasks.
    """
    pool = await get_pool()

    try:
        async with pool.acquire() as conn:
            tg_rows = await conn.fetch(
                """
                SELECT chat_id, msg_id, chat_name, task_summary,
                       priority, msg_date, created_at
                FROM tg_tasks
                """
            )

            slack_rows = await conn.fetch(
                """
                SELECT e.id, e.type, e.title, e.status, e.channel_id,
                       c.name AS channel_name,
                       e.due_text, e.created_at
                FROM entities e
                LEFT JOIN channels c ON c.id = e.channel_id
                WHERE e.type = $1 AND e.status != 'closed'
                ORDER BY e.created_at DESC
                """,
                entity_type,
            )
    except asyncpg.PostgresError as e:
        raise HTTPException(status_code=503, detail=f"DB error: {e}")

    telegram = []
    for r in tg_rows:
        lp = live_priority_from_row(float(r["priority"]), r["created_at"])
        telegram.append(TelegramTask(
            id=f"{r['chat_id']}_{r['msg_id']}",
            title=r["task_summary"] or r["chat_name"],
            chat_name=r["chat_name"],
            priority=float(r["priority"]),
            live_priority=round(lp, 2),
            urgency=priority_label(lp),
            created_at=_iso(r["created_at"]),
            msg_date=_iso(r["msg_date"]),
        ))

    # Сортировка по live_priority (что видно в самом Telegram-боте),
    # не по сырому priority.
    telegram.sort(key=lambda t: t.live_priority, reverse=True)

    slack = [
        SlackTask(
            id=r["id"],
            title=r["title"],
            channel_id=r["channel_id"],
            channel_name=r["channel_name"],
            entity_type=r["type"],
            status=r["status"],
            created_at=_iso(r["created_at"]),
            due_text=r["due_text"],
        )
        for r in slack_rows
    ]

    return TasksResponse(
        telegram=telegram,
        slack=slack,
        fetched_at=datetime.now(timezone.utc).isoformat(),
    )


@app.get("/api/pending", response_model=PendingResponse)
async def get_pending():
    """
    Возвращает Telegram-сообщения из tg_pending — это "висящие"
    вопросы/просьбы, ожидающие твоего ответа. Это отдельная сущность от
    задач (tg_tasks): pending создаётся для ЛЮБОГО сообщения с
    needs_reply=True, а задача — только для того подмножества, которое
    дополнительно распознано как is_task=True (поручение/просьба сделать
    что-то). Одно сообщение может быть и pending, и задачей одновременно.

    Основной путь закрытия pending остаётся прежним и приоритетным:
    он закрывается сам, когда отвечаешь в чате (on_outgoing →
    state_remove_chat в userbot.py). Дополнительный осознанный путь —
    POST /api/pending/{pending_key}/remove ниже, тот же паттерн "очередь
    команд", что и close_task для задач. Это principled exception к
    прежнему правилу "pending закрывается только реальным ответом в
    чате", а не оверрайд этого правила — оба пути работают параллельно
    (см. докстринг у remove_pending).
    """
    pool = await get_pool()

    try:
        async with pool.acquire() as conn:
            rows = await conn.fetch(
                """
                SELECT chat_id, msg_id, name, priority, reason,
                       needs_reply, msg_date, created_at
                FROM tg_pending
                """
            )
    except asyncpg.PostgresError as e:
        raise HTTPException(status_code=503, detail=f"DB error: {e}")

    pending = []
    for r in rows:
        lp = live_priority_from_row(float(r["priority"]), r["created_at"])
        pending.append(TelegramPending(
            id=f"{r['chat_id']}_{r['msg_id']}",
            name=r["name"] or "Unknown",
            priority=float(r["priority"]),
            live_priority=round(lp, 2),
            urgency=priority_label(lp),
            reason=r["reason"],
            needs_reply=r["needs_reply"],
            created_at=_iso(r["created_at"]),
            msg_date=_iso(r["msg_date"]),
        ))

    pending.sort(key=lambda p: p.live_priority, reverse=True)

    return PendingResponse(
        pending=pending,
        fetched_at=datetime.now(timezone.utc).isoformat(),
    )


@app.post("/api/tasks/{task_key}/close", response_model=CloseTaskResponse)
async def close_task(task_key: str):
    """
    Ставит в очередь команду "закрыть задачу" для Telegram-бота.

    ВАЖНО: этот эндпоинт НЕ удаляет/не редактирует строку в tg_tasks
    напрямую. Бот (userbot.py) хранит state.json как единственный
    источник истины и полностью перезатирает tg_tasks при каждом своём
    save_state(). Прямой DELETE отсюда был бы откатан на следующем
    сохранении бота. Вместо этого здесь кладётся запись в
    tg_dashboard_actions — бот сам разбирает эту очередь в своём
    dashboard_commands_loop (опрашивает Postgres каждые ~15с) и
    закрывает задачу тем же путём, что и обычный ручной /taskdone.

    Поэтому закрытие не мгновенное — применится в течение ~15-30 секунд
    после нажатия, не сразу после ответа этого эндпоинта.

    Только для Telegram. Для Slack — отдельный эндпоинт
    POST /api/slack/{entity_id}/close ниже, со своей очередью команд
    (slack_dashboard_actions, не tg_dashboard_actions) — см. докстринг
    там про то, почему это не один и тот же механизм.
    """
    pool = await get_pool()

    try:
        async with pool.acquire() as conn:
            exists = await conn.fetchval(
                "SELECT 1 FROM tg_tasks WHERE key = $1",
                task_key,
            )
            if not exists:
                raise HTTPException(
                    status_code=404,
                    detail=f"Задача {task_key} не найдена в tg_tasks (уже закрыта?)",
                )

            action_id = await conn.fetchval(
                """
                SELECT id FROM tg_dashboard_actions
                WHERE task_key = $1 AND action = 'close_task' AND status = 'pending'
                """,
                task_key,
            )
            if action_id is None:
                action_id = await conn.fetchval(
                    """
                    INSERT INTO tg_dashboard_actions (action, task_key, status)
                    VALUES ('close_task', $1, 'pending')
                    RETURNING id
                    """,
                    task_key,
                )
    except asyncpg.PostgresError as e:
        raise HTTPException(status_code=503, detail=f"DB error: {e}")

    return CloseTaskResponse(
        task_key=task_key,
        queued=True,
        action_id=action_id,
        message="Команда на закрытие поставлена в очередь, бот применит её в течение ~30 секунд.",
    )


@app.post("/api/pending/{pending_key}/remove", response_model=RemovePendingResponse)
async def remove_pending(pending_key: str):
    """
    Ставит в очередь команду "убрать pending" для Telegram-бота.

    Полный архитектурный аналог close_task() выше — те же самые
    инварианты и та же причина их соблюдать:

      - backend НЕ удаляет/не редактирует строку в tg_pending напрямую.
        userbot.py хранит state.json как единственный источник истины
        и полностью перезатирает tg_pending при каждом своём
        save_state() — прямой DELETE отсюда был бы откатан на следующем
        сохранении бота (ровно та же причина, что и у tg_tasks).
      - вместо прямого удаления — INSERT в tg_dashboard_actions с
        action='remove_pending' (вместо 'close_task'); тот же столбец
        task_key используется для хранения pending_key — отдельной
        колонки под pending не заводится (см. enqueue_remove_pending
        в tg_db.py), потому что колонка action в той же строке
        однозначно говорит, какой это тип команды.
      - бот разбирает эту очередь в том же dashboard_commands_loop, что
        и close_task, просто для action='remove_pending' вызывает
        remove_pending_from_dashboard() вместо close_task_from_dashboard()
        — без редактирования сообщений в Telegram (у pending нет
        notification_msg_id, см. докстринг в userbot.py).
      - применяется не мгновенно — в течение ~15-30 секунд после
        постановки в очередь, как и close_task.

    Архитектурная пометка (важно держать в голове, не код-деталь):
    это principled exception к прежнему правилу "pending закрывается
    только реальным ответом в чате" — оба пути теперь работают
    параллельно. Если ты убрал pending с сайта, а потом всё равно
    ответил в чате — state_remove_chat() в боте просто не найдёт такой
    ключ и пройдёт тихо, без ошибки.

    Защита от дублей идентична close_task: если на этот pending_key уже
    есть необработанная (status='pending') команда remove_pending — не
    создаёт вторую, возвращает id существующей.

    ПОДТВЕРЖДЕНО РАБОЧИМ END-TO-END в проде.
    """
    pool = await get_pool()

    try:
        async with pool.acquire() as conn:
            exists = await conn.fetchval(
                "SELECT 1 FROM tg_pending WHERE key = $1",
                pending_key,
            )
            if not exists:
                raise HTTPException(
                    status_code=404,
                    detail=f"Pending {pending_key} не найден в tg_pending (уже закрыт ответом в чате?)",
                )

            action_id = await conn.fetchval(
                """
                SELECT id FROM tg_dashboard_actions
                WHERE task_key = $1 AND action = 'remove_pending' AND status = 'pending'
                """,
                pending_key,
            )
            if action_id is None:
                action_id = await conn.fetchval(
                    """
                    INSERT INTO tg_dashboard_actions (action, task_key, status)
                    VALUES ('remove_pending', $1, 'pending')
                    RETURNING id
                    """,
                    pending_key,
                )
    except asyncpg.PostgresError as e:
        raise HTTPException(status_code=503, detail=f"DB error: {e}")

    return RemovePendingResponse(
        pending_key=pending_key,
        queued=True,
        action_id=action_id,
        message="Команда на удаление pending поставлена в очередь, бот применит её в течение ~30 секунд.",
    )


@app.post("/api/slack/{entity_id}/close", response_model=CloseSlackEntityResponse)
async def close_slack_entity(entity_id: str):
    """
    Ставит в очередь команду "закрыть сущность" для Slack-бота.

    Архитектурно похоже на close_task()/remove_pending() выше (тот же
    принцип "не трогать БД напрямую, положить команду в очередь, бот
    сам разберёт"), но НЕ идентично по причине и по таблице:

    - У Telegram прямой DELETE/UPDATE был бы откатан на следующем
      save_state() бота, потому что state.json — единственный источник
      истины и перезатирается целиком (DELETE+INSERT).
    - У Slack похожая, но не идентичная причина: db.py save() делает
      INSERT ... ON CONFLICT DO UPDATE, но пишет именно ту копию
      сущности, что лежит в app_state бота в памяти НА МОМЕНТ его
      собственного save(). Если этот эндпоинт сделает прямой
      UPDATE entities SET status='closed' между двумя poll-циклами
      бота — бот на своём следующем save() перезапишет статус обратно
      на 'open', потому что в его app_state эта сущность всё ещё
      открыта (бот не знает, что сайт её закрыл). Поэтому здесь тоже
      обязательна очередь команд.

    Команда кладётся в ОТДЕЛЬНУЮ таблицу slack_dashboard_actions, не в
    tg_dashboard_actions — разные форматы ID (entity_id вида "task_xxx"
    у Slack vs "{chat_id}_{msg_id}" у Telegram) и разные потребители
    очереди в разных процессах/файлах (slack_assistant.py vs
    userbot.py). Видеть тут смешение было бы источником путаницы, не
    экономией кода.

    Slack-бот разбирает эту очередь в handle_dashboard_actions()
    (slack_assistant.py), вызываемой внутри run_poll_cycle() ДО save() —
    см. докстринг там. У Slack-бота нет отдельного частого цикла команд,
    как dashboard_commands_loop у Telegram (раз в ~15с) — есть только
    один run_poll_cycle() раз в POLL_INTERVAL (по умолчанию 300с/5мин).
    Поэтому закрытие применяется не за ~15-30с, а в течение одного
    poll-цикла, то есть МЕДЛЕННЕЕ, чем у Telegram — до 5 минут.
    """
    pool = await get_pool()

    try:
        async with pool.acquire() as conn:
            row = await conn.fetchrow(
                "SELECT status FROM entities WHERE id = $1",
                entity_id,
            )
            if row is None:
                raise HTTPException(
                    status_code=404,
                    detail=f"Сущность {entity_id} не найдена в entities",
                )
            if row["status"] == "closed":
                raise HTTPException(
                    status_code=409,
                    detail=f"Сущность {entity_id} уже закрыта",
                )

            action_id = await conn.fetchval(
                """
                SELECT id FROM slack_dashboard_actions
                WHERE entity_id = $1 AND action = 'close_entity' AND status = 'pending'
                """,
                entity_id,
            )
            if action_id is None:
                action_id = await conn.fetchval(
                    """
                    INSERT INTO slack_dashboard_actions (action, entity_id, status)
                    VALUES ('close_entity', $1, 'pending')
                    RETURNING id
                    """,
                    entity_id,
                )
    except HTTPException:
        raise
    except asyncpg.PostgresError as e:
        raise HTTPException(status_code=503, detail=f"DB error: {e}")

    return CloseSlackEntityResponse(
        entity_id=entity_id,
        queued=True,
        action_id=action_id,
        message="Команда на закрытие поставлена в очередь, бот применит её в течение ~5 минут (следующий poll-цикл).",
    )


@app.get("/api/archive", response_model=ArchiveResponse)
async def get_archive(limit: int = 200):
    """
    Возвращает архив выполненных задач и убранных pending — для просмотра
    истории (сколько сделано и когда), по обоим источникам.

    Telegram: читает append-only таблицы tg_tasks_archive / tg_pending_archive
    — они НИКОГДА не перезатираются save_state() бота (в отличие от
    tg_tasks/tg_pending), бот только дописывает туда строку в момент
    закрытия/убирания записи, через любой путь (dashboard / reply "done"
    в чате / /taskdone / обычный ответ в чате).

    Slack: читает entities WHERE status='closed' — отдельной archive-таблицы
    тут нет и не нужна, потому что db.py save() делает INSERT ON CONFLICT
    DO UPDATE (не DELETE+INSERT, как у Telegram), поэтому закрытые сущности
    никогда не удаляются из entities, история уже лежит там же, где и
    активные задачи (см. get_tasks() выше) — просто фильтруется по статусу.

    Этот эндпоинт ЧИСТО READ-ONLY: не пишет ничего, не ставит команды в
    очередь — в отличие от close_task/remove_pending выше, тут нет бота на
    другом конце, которому нужно что-то применять. Поэтому ответ
    мгновенный, без задержки ~15-30с.

    limit ограничивает количество строк на каждую из трёх выборок
    (отдельно), по умолчанию 200 последних по дате закрытия/удаления.
    """
    pool = await get_pool()

    try:
        async with pool.acquire() as conn:
            task_rows = await conn.fetch(
                """
                SELECT key, chat_name, task_summary, priority,
                       created_at, closed_at, closed_via
                FROM tg_tasks_archive
                ORDER BY closed_at DESC
                LIMIT $1
                """,
                limit,
            )
            pending_rows = await conn.fetch(
                """
                SELECT key, name, reason, priority,
                       created_at, removed_at, removed_via
                FROM tg_pending_archive
                ORDER BY removed_at DESC
                LIMIT $1
                """,
                limit,
            )
            # НОВОЕ: закрытые Slack-сущности. Без отдельной archive-таблицы —
            # entities.status='closed' уже не перезатирается db.py save()
            # (там ON CONFLICT DO UPDATE, не DELETE+INSERT), так что история
            # просто фильтруется из той же таблицы, что и активные задачи в
            # get_tasks() выше. closed_at используется и для сортировки, и
            # для лимита — закрытые сущности без closed_at (не должно
            # случаться в норме) попадут в конец сортировки через NULLS LAST.
            slack_rows = await conn.fetch(
                """
                SELECT e.id, e.type, e.title, e.channel_id,
                       c.name AS channel_name,
                       e.created_at, e.closed_at, e.close_reason
                FROM entities e
                LEFT JOIN channels c ON c.id = e.channel_id
                WHERE e.status = 'closed'
                ORDER BY e.closed_at DESC NULLS LAST
                LIMIT $1
                """,
                limit,
            )
    except asyncpg.PostgresError as e:
        raise HTTPException(status_code=503, detail=f"DB error: {e}")

    tasks = [
        ArchivedTask(
            key=r["key"],
            chat_name=r["chat_name"],
            task_summary=r["task_summary"],
            priority=float(r["priority"]) if r["priority"] is not None else None,
            created_at=_iso(r["created_at"]),
            closed_at=_iso(r["closed_at"]),
            closed_via=r["closed_via"],
        )
        for r in task_rows
    ]

    pending = [
        ArchivedPending(
            key=r["key"],
            name=r["name"],
            reason=r["reason"],
            priority=float(r["priority"]) if r["priority"] is not None else None,
            created_at=_iso(r["created_at"]),
            removed_at=_iso(r["removed_at"]),
            removed_via=r["removed_via"],
        )
        for r in pending_rows
    ]

    slack = [
        ArchivedSlackEntity(
            id=r["id"],
            title=r["title"],
            channel_id=r["channel_id"],
            channel_name=r["channel_name"],
            entity_type=r["type"],
            created_at=_iso(r["created_at"]),
            closed_at=_iso(r["closed_at"]),
            close_reason=r["close_reason"],
        )
        for r in slack_rows
    ]

    return ArchiveResponse(
        tasks=tasks,
        pending=pending,
        slack=slack,
        fetched_at=datetime.now(timezone.utc).isoformat(),
    )


@app.get("/api/health")
async def health():
    """Простая проверка, что backend и БД живы."""
    try:
        pool = await get_pool()
        async with pool.acquire() as conn:
            await conn.fetchval("SELECT 1")
        return {"status": "ok"}
    except Exception as e:
        raise HTTPException(status_code=503, detail=f"DB unreachable: {e}")


def _iso(dt) -> Optional[str]:
    if dt is None:
        return None
    if isinstance(dt, str):
        return dt
    return dt.isoformat()


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)