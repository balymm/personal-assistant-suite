# Telegram Work Assistant

Userbot для Telegram на базе Telethon. Он просматривает диалоги, находит сообщения, на которые нужно ответить, выделяет задачи, ведет dashboard в служебном чате и умеет напоминать о зависших задачах.

AI-анализ опциональный. Если `USE_AI=false` или не задан ни один ключ провайдера, бот работает через встроенную fallback-логику.

## Возможности

- сканирование входящих сообщений и диалогов;
- список pending-чатов, где нужен ответ;
- отдельный список найденных задач;
- служебный чат с dashboard;
- команды для статистики, ручного скана и закрытия задач;
- fallback-цепочка LLM-провайдеров: NVIDIA NIM, OpenRouter, OpenAI;
- режим `--dry-run` без записи состояния на диск.

## Установка

Нужен Python 3.10+.

```bash
python -m venv .venv
.venv\Scripts\activate
pip install -r requirements.txt
```

## Настройка

Создайте файл `.env` рядом с `bot.py`.

Минимальная конфигурация:

```env
API_ID=123456
API_HASH=your_telegram_api_hash
SESSION=my_session
USE_AI=false
```

`API_ID` и `API_HASH` можно получить в Telegram API: `my.telegram.org`.

Опциональные настройки:

```env
# Служебный чат
SERVICE_CHAT_TITLE=🤖 Work Assistant

# Сканирование
DIALOGS_LIMIT=200
RESCAN_INTERVAL=300
MAX_AI_CALLS_PER_RUN=50
TASK_REMINDER_HOURS=48
LOG_LEVEL=INFO

# AI
USE_AI=true

# NVIDIA NIM
NVIDIA_NIM_KEY=your_nvidia_key
NVIDIA_MODEL_1=deepseek-ai/deepseek-v4-flash
NVIDIA_MODEL_2=moonshotai/kimi-k2.6
NVIDIA_MODEL_3=z-ai/glm-5.1

# OpenRouter
OPENROUTER_KEY=your_openrouter_key
OPENROUTER_MODEL=mistralai/mistral-7b-instruct:free

# OpenAI
OPENAI_KEY=your_openai_key
OPENAI_MODEL=gpt-4o-mini
```

## Запуск

```bash
python bot.py
```

Первый запуск попросит авторизоваться в Telegram. После входа Telethon создаст session-файл, имя которого задается переменной `SESSION`.

Проверочный запуск без записи state-файлов:

```bash
python bot.py --dry-run
```

## Команды

Команды пишутся исходящими сообщениями в Telegram.

```text
/stats              показать статистику
/done <имя>         убрать чат из pending по части имени
/clear              очистить весь pending-список
/scan               запустить ручное пересканирование
/tasks              показать найденные задачи
/taskdone <номер>   удалить задачу из списка
/providers          показать активную LLM fallback-цепочку
```

Чтобы закрыть задачу из уведомления, ответьте на сообщение бота:

```text
done
done 1
done 2
сделано 3
```

## Файлы состояния

Бот создает рабочие файлы рядом со скриптом:

- `state.json` - pending-чаты и задачи;
- `state.json.bak` - резервная копия состояния;
- `processed_msgs.json` - обработанные сообщения;
- `task_notifications.json` - связи уведомлений с задачами;
- `dashboard_msg_id.txt` - id сообщения dashboard;
- `<SESSION>.session` - Telegram session-файл.

Эти файлы не стоит коммитить в публичный репозиторий.

## Приватность

По логике проекта текст сообщений анализируется в памяти. В файлы состояния сохраняются только метаданные: id чата, id сообщения, название чата, приоритет, timestamp и краткое описание задачи.

Если включен `USE_AI=true`, текст сообщений отправляется выбранному LLM-провайдеру для анализа. Используйте этот режим только если вас устраивают правила обработки данных выбранного провайдера.
