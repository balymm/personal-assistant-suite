# Personal Slack Work Assistant

Персональный Slack-агент для одного пользователя. Агент читает доступные тебе Slack-каналы и личные сообщения, выделяет рабочие сущности через эвристики и LLM, сохраняет состояние в PostgreSQL и пишет уведомления в отдельный Slack-канал.

Агент умеет отслеживать:

- задачи, явно адресованные тебе;
- вопросы, на которые от тебя ждут ответ;
- решения, риски и блокеры;
- напоминания и дедлайны;
- задачи, которые, судя по твоему ответу в треде, уже выполнены;
- устаревшие задачи, которые долго висят открытыми.

## Структура проекта

```text
slack_assistant.py  # основной polling-цикл, Slack API, уведомления, команды
llm.py              # вызовы OpenRouter/OpenAI и парсинг JSON-ответов
db.py               # хранилище состояния в PostgreSQL через asyncpg
state.py            # старое файловое хранилище, оставлено как совместимый API
schema.sql          # схема PostgreSQL для состояния агента
requirements.txt    # Python-зависимости
.env                # локальные секреты и настройки, не коммитить
```

В текущей версии основной файл импортирует `db.py`:

```python
import db as st
```

Поэтому рабочее хранилище агента - PostgreSQL, а не `state.json`.

## Требования

- Python 3.10 или новее.
- PostgreSQL с созданной базой данных.
- Slack App с user token и bot token.
- Хотя бы один LLM-ключ: `OPENROUTER_API_KEY` или `OPENAI_API_KEY`. Без LLM агент продолжит работать, но будет опираться только на эвристики и будет менее точным.

## Установка

```bash
python -m venv .venv
.venv\Scripts\activate
pip install -r requirements.txt
```

Создай файл `.env` в корне проекта и заполни настройки. Пример:

```env
SLACK_USER_TOKEN=xoxp-...
SLACK_BOT_TOKEN=xoxb-...
MY_SLACK_USER_ID=U1234567890
ASSISTANT_CHANNEL_ID=C1234567890

PGHOST=localhost
PGPORT=5432
PGDATABASE=assistant_db
PGUSER=postgres
PGPASSWORD=postgres
PGSCHEMA=public

OPENROUTER_API_KEY=
OPENAI_API_KEY=

POLL_INTERVAL=300
IGNORE_BEFORE_DAYS=30
DISPLAY_TZ_OFFSET=5
ALLOWED_CHANNELS=
MAX_LLM_BATCH=25
EOD_DIGEST_HOUR_START=17
EOD_DIGEST_HOUR_END=19
EOD_MAX_MESSAGES_PER_CHANNEL=40
EOD_MAX_TOTAL_MESSAGES=400
CLOSE_REACTION_EMOJI=white_check_mark
```

## Подготовка PostgreSQL

Создай базу данных, указанную в `PGDATABASE`, и примени схему:

```bash
psql -U postgres -d assistant_db -f schema.sql
```

Если в одной базе нужно держать нескольких людей отдельно, используй разные PostgreSQL schemas. Например, для второго пользователя:

```bash
python scripts/create_pg_schema.py assistant_other_user
```

Если удобнее через `psql`, эквивалент:

```bash
psql -U postgres -d assistant_db -c "CREATE SCHEMA IF NOT EXISTS assistant_other_user;"
psql -U postgres -d assistant_db -c "SET search_path TO assistant_other_user;" -f schema.sql
```

И в `.env` для запуска агента этого пользователя:

```env
PGSCHEMA=assistant_other_user
```

Схема создает таблицы:

- `meta` - глобальные курсоры, timestamp последнего polling-цикла и timestamp dashboard-сообщения;
- `cursors` - последний прочитанный Slack timestamp по каждому каналу;
- `channels` - краткая память по каналам;
- `threads` - память по Slack-тредам;
- `entities` - задачи, вопросы, решения, риски и напоминания.

## Настройка Slack App

Открой https://api.slack.com/apps и создай приложение через `Create New App -> From scratch`.

### Bot Token Scopes

Для bot token нужны права на отправку и обновление сообщений:

- `chat:write`
- `im:write`

После установки приложения скопируй `Bot User OAuth Token` в `SLACK_BOT_TOKEN`.

### User Token Scopes

User token используется для чтения каналов, личных сообщений, пользователей и реакций:

- `channels:read`
- `channels:history`
- `groups:read`
- `groups:history`
- `im:read`
- `im:history`
- `mpim:read`
- `mpim:history`
- `users:read`
- `reactions:read`

После установки приложения скопируй `User OAuth Token` в `SLACK_USER_TOKEN`. В коде ожидается user token формата `xoxp-...`.

### Канал уведомлений

Создай отдельный канал, например `#work-assistant`, добавь туда бота и укажи ID канала в `ASSISTANT_CHANNEL_ID`.

ID канала можно взять из ссылки Slack: часть после `/archives/`, например `C1234567890`.

## Запуск

```bash
python slack_assistant.py
```

При старте агент:

1. Проверяет `SLACK_USER_TOKEN` через `auth_test`.
2. Загружает состояние из PostgreSQL.
3. Получает список каналов и DM, где доступен пользователь.
4. Читает новые сообщения начиная с сохраненных курсоров.
5. Буферизует кандидатов на задачи/вопросы/риски.
6. Отправляет батчи в LLM.
7. Сохраняет найденные сущности в PostgreSQL.
8. Обновляет dashboard в `ASSISTANT_CHANNEL_ID`.

## Как агент выбирает каналы

По умолчанию агент сканирует все public/private каналы, IM и MPIM, где состоит пользователь или которые доступны user token.

Чтобы ограничить список обычных каналов, задай `ALLOWED_CHANNELS`:

```env
ALLOWED_CHANNELS=team-backend,C1234567890
```

Можно указывать имена каналов или Slack ID через запятую. Личные сообщения проходят независимо от `ALLOWED_CHANNELS`.

## Команды в Slack

Команды пишутся обычным сообщением от твоего пользователя в канал `ASSISTANT_CHANNEL_ID`. Slash-команды не настраиваются.

```text
done ID
done ID1 ID2 ID3
close ID
закрыть ID
готово ID
```

Закрывает одну или несколько сущностей. Можно передавать полный ID или уникальную часть ID.

```text
keep ID
оставить ID
```

Возвращает задачу из `probably_done` в `open`.

```text
list
list task
list question
list reminder
список
задачи
```

Показывает открытые элементы.

```text
help
помощь
?
```

Показывает краткую подсказку по командам.

Также задачу можно закрыть реакцией: поставь `✅` на уведомление агента. Эмодзи настраивается через `CLOSE_REACTION_EMOJI`; по умолчанию используется Slack-имя `white_check_mark`.

## LLM fallback

`llm.py` сначала пробует OpenRouter, затем OpenAI:

1. `OPENROUTER_API_KEY` -> `https://openrouter.ai/api/v1/chat/completions`, модель `openrouter/free`.
2. `OPENAI_API_KEY` -> `https://api.openai.com/v1/chat/completions`, модель `gpt-4o-mini`.

Если оба провайдера недоступны, агент логирует fallback и использует эвристики для сообщений с высокой уверенностью.

## Основные настройки

| Переменная | По умолчанию | Назначение |
|---|---:|---|
| `SLACK_USER_TOKEN` | пусто | User OAuth Token `xoxp-...` для чтения Slack |
| `SLACK_BOT_TOKEN` | пусто | Bot token `xoxb-...` для уведомлений |
| `MY_SLACK_USER_ID` | пусто | Slack ID пользователя, для которого работает агент |
| `ASSISTANT_CHANNEL_ID` | пусто | Канал для dashboard, уведомлений и команд |
| `PGHOST` | `localhost` | Хост PostgreSQL |
| `PGPORT` | `5432` | Порт PostgreSQL |
| `PGDATABASE` | `assistant_db` | Имя базы данных |
| `PGUSER` | пусто | Пользователь PostgreSQL |
| `PGPASSWORD` | пусто | Пароль PostgreSQL |
| `PGSCHEMA` | `public` | PostgreSQL schema с таблицами конкретного пользователя |
| `POLL_INTERVAL` | `300` | Пауза между polling-циклами, секунды |
| `IGNORE_BEFORE_DAYS` | `30` | Не читать очень старые сообщения при первом проходе |
| `DISPLAY_TZ_OFFSET` | `5` | Смещение локального времени для dashboard и EOD |
| `ALLOWED_CHANNELS` | пусто | Allowlist каналов по имени или ID |
| `MAX_LLM_BATCH` | `25` | Максимум сообщений в одном LLM-батче |
| `EOD_DIGEST_HOUR_START` | `17` | Начало окна вечернего дайджеста |
| `EOD_DIGEST_HOUR_END` | `19` | Конец окна вечернего дайджеста |
| `EOD_MAX_MESSAGES_PER_CHANNEL` | `40` | Лимит сообщений на канал для EOD |
| `EOD_MAX_TOTAL_MESSAGES` | `400` | Общий лимит сообщений для EOD |
| `CLOSE_REACTION_EMOJI` | `white_check_mark` | Slack-имя реакции для закрытия |
| `OPENROUTER_API_KEY` | пусто | Основной LLM-провайдер |
| `OPENAI_API_KEY` | пусто | Fallback LLM-провайдер |

## Логика обработки

```text
Slack polling
  -> фильтрация системных сообщений и сообщений от ботов
  -> эвристическая классификация SKIP / MAYBE / FORCE
  -> буфер кандидатов
  -> LLM-анализ батча
  -> валидация JSON
  -> дедупликация открытых сущностей
  -> запись в PostgreSQL
  -> уведомление и обновление dashboard
```

Для сообщений, где тебя явно упомянули, агент чаще выбирает `FORCE`. Для DM используется более строгая логика: агент пытается отсечь smalltalk, риторические вопросы и общие рассуждения.

## Статусы сущностей

- `open` - активная сущность;
- `probably_done` - агент увидел в треде сигнал выполнения, но ждет подтверждения;
- `closed` - закрыто вручную, реакцией или логикой агента.

Типы сущностей:

- `task`
- `question`
- `decision`
- `risk`
- `reminder`

## Проверка установки

Минимальная проверка без запуска агента:

```bash
python -m py_compile slack_assistant.py llm.py db.py state.py
```

Если зависимости установлены и PostgreSQL доступен, запусти:

```bash
python slack_assistant.py
```

В логах должно появиться сообщение об успешной Slack-аутентификации и создании пула PostgreSQL.
