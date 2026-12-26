-- schema.sql — схема для assistant_db
--
-- Прямое отражение state.json (state.py) в реляционные таблицы.
-- Применить один раз: psql -U <user> -d assistant_db -f schema.sql
-- (или открыть в DataGrip и выполнить как script)

-- ---------------------------------------------------------------------------
-- meta — одна строка с глобальными настройками/курсорами агента
-- ---------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS meta (
    id              SMALLINT PRIMARY KEY DEFAULT 1 CHECK (id = 1),  -- ровно одна строка
    version         TEXT NOT NULL DEFAULT '1.0',
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_poll       TIMESTAMPTZ,
    commands_cursor TEXT,
    dashboard_ts    TEXT
);

INSERT INTO meta (id) VALUES (1) ON CONFLICT (id) DO NOTHING;

-- ---------------------------------------------------------------------------
-- cursors — последний прочитанный ts по каждому Slack-каналу
-- ---------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS cursors (
    channel_id  TEXT PRIMARY KEY,
    ts          TEXT NOT NULL
);

-- ---------------------------------------------------------------------------
-- channels — краткая память каналов (обновляется редко)
-- ---------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS channels (
    id                      TEXT PRIMARY KEY,
    name                    TEXT,
    summary                 TEXT,
    summary_updated_at      TIMESTAMPTZ,
    messages_since_summary  INTEGER NOT NULL DEFAULT 0
);

-- ---------------------------------------------------------------------------
-- threads — память по тредам. id = "channel_id:thread_ts", как в state.py
-- ---------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS threads (
    id              TEXT PRIMARY KEY,
    channel_id      TEXT NOT NULL,
    thread_ts       TEXT NOT NULL,
    status          TEXT NOT NULL DEFAULT 'active'
                        CHECK (status IN ('active', 'resolved', 'stale')),
    summary         TEXT,
    message_count   INTEGER NOT NULL DEFAULT 0,
    my_reply_count  INTEGER NOT NULL DEFAULT 0,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_activity   TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (channel_id, thread_ts)
);

CREATE INDEX IF NOT EXISTS idx_threads_channel ON threads (channel_id);

-- ---------------------------------------------------------------------------
-- entities — задачи / вопросы / решения / риски / напоминания
-- ---------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS entities (
    id              TEXT PRIMARY KEY,
    type            TEXT NOT NULL
                        CHECK (type IN ('task', 'question', 'decision', 'risk', 'reminder')),
    title           TEXT NOT NULL,
    status          TEXT NOT NULL DEFAULT 'open'
                        CHECK (status IN ('open', 'probably_done', 'closed')),
    channel_id      TEXT NOT NULL,
    thread_ts       TEXT,
    source_ts       TEXT,
    source_text     TEXT,
    requester_id    TEXT,
    due_text        TEXT,
    extracted_by    TEXT NOT NULL DEFAULT 'heuristic'
                        CHECK (extracted_by IN ('heuristic', 'llm')),
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    reminded_at     TIMESTAMPTZ,
    reminder_count  INTEGER NOT NULL DEFAULT 0,
    closed_at       TIMESTAMPTZ,
    close_reason    TEXT,
    notify_ts       TEXT
);

-- Используются в get_open_entities / get_stale_entities / find_similar_open_entity
CREATE INDEX IF NOT EXISTS idx_entities_status_type ON entities (status, type);
CREATE INDEX IF NOT EXISTS idx_entities_channel_thread ON entities (channel_id, thread_ts);
CREATE INDEX IF NOT EXISTS idx_entities_notify_ts ON entities (notify_ts) WHERE notify_ts IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_entities_created_at ON entities (created_at DESC);