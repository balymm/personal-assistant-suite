import { useEffect, useState, useCallback, useRef } from 'react'
import TaskCard from './TaskCard.jsx'

// Адрес backend. Если запускаешь backend на другом порту/хосте — поменяй здесь.
{/*const API_BASE = 'http://localhost:8000'*/}
const API_BASE = 'https://assistant-relq.onrender.com'
const POLL_INTERVAL_MS = 7000

const ENTITY_TYPES = [
  { value: 'task', label: 'Задачи' },
  { value: 'question', label: 'Вопросы' },
  { value: 'decision', label: 'Решения' },
  { value: 'risk', label: 'Риски' },
  { value: 'reminder', label: 'Напоминания' },
]

const TG_SORT_OPTIONS = [
  { value: 'priority', label: 'По приоритету' },
  { value: 'newest', label: 'Сначала новые' },
  { value: 'oldest', label: 'Сначала старые' },
]

// Какую вкладку Telegram показываем: подтверждённые задачи (tg_tasks)
// или "висящие" сообщения, ожидающие ответа (tg_pending). Это две разные
// сущности на backend — /api/tasks и /api/pending соответственно.
const TG_VIEWS = [
  { value: 'tasks', label: 'Задачи' },
  { value: 'pending', label: 'Pending' },
]

// НОВОЕ: переключатель верхнего уровня — обычная доска (board) или архив
// (archive). Архив — это отдельный режим, не вкладка внутри board, потому
// что показывает данные из совсем других таблиц (tg_tasks_archive /
// tg_pending_archive через GET /api/archive), не из tg_tasks/tg_pending/
// entities.
const VIEWS = [
  { value: 'board', label: 'Доска' },
  { value: 'archive', label: 'Архив' },
]

function sortTelegram(list, sortBy) {
  const copy = [...list]
  if (sortBy === 'priority') {
    copy.sort((a, b) => b.live_priority - a.live_priority)
  } else if (sortBy === 'newest') {
    copy.sort((a, b) => new Date(b.created_at) - new Date(a.created_at))
  } else if (sortBy === 'oldest') {
    copy.sort((a, b) => new Date(a.created_at) - new Date(b.created_at))
  }
  return copy
}

export default function App() {
  const [data, setData] = useState({ telegram: [], slack: [] })
  const [pending, setPending] = useState([])
  const [entityType, setEntityType] = useState('task')
  const [tgView, setTgView] = useState('tasks')
  const [tgSort, setTgSort] = useState('priority')
  const [loading, setLoading] = useState(true)
  const [error, setError] = useState(null)
  const [lastUpdated, setLastUpdated] = useState(null)

  // НОВОЕ: режим верхнего уровня (board/archive) + состояние архива.
  // Архив грузится отдельно, только когда view === 'archive' — не висит
  // в общем поллинге fetchAll, потому что это история, а не живые
  // данные, которым нужен POLL_INTERVAL_MS = 7000.
  const [view, setView] = useState('board')
  const [archive, setArchive] = useState({ tasks: [], pending: [], slack: [] })
  const [archiveLoading, setArchiveLoading] = useState(false)
  const [archiveError, setArchiveError] = useState(null)

  // Задачи, которые уже отправлены на закрытие с этого браузера, но бот
  // (dashboard_commands_loop, опрашивает Postgres каждые ~15с) ещё мог не
  // успеть их физически закрыть в tg_tasks. Backend продолжит отдавать их
  // в /api/tasks, пока бот не обработает очередь — поэтому скрываем их
  // на фронте локально, не дожидаясь следующего удаления на сервере.
  const closingIdsRef = useRef(new Set())

  // closingPendingIdsRef — полный аналог closingIdsRef выше, но для
  // pending-карточек, убранных через POST /api/pending/{id}/remove.
  // Та же причина существования: бот подхватывает action='remove_pending'
  // из tg_dashboard_actions не мгновенно (~15-30с), а backend продолжит
  // отдавать эту запись в /api/pending, пока бот реально не уберёт её из
  // state["pending"] — поэтому скрываем её на фронте локально сразу
  // после успешного ответа сервера, не дожидаясь следующего поллинга.
  const closingPendingIdsRef = useRef(new Set())

  // НОВОЕ: closingSlackIdsRef — тот же паттерн, что closingIdsRef выше,
  // но для Slack-сущностей, закрытых через POST /api/slack/{id}/close.
  // Отдельный Set, не общий с closingIdsRef — id-пространства разные
  // (entity_id вида "task_xxx" у Slack vs "{chat_id}_{msg_id}" у
  // Telegram), пересечение значений как строк не ожидается, но держать
  // их раздельно — явный, не случайный инвариант. ВАЖНО отличие от
  // Telegram: бот применяет закрытие не за ~15-30с, а в течение одного
  // poll-цикла (до ~5 минут) — карточка может оставаться скрытой
  // локально дольше, прежде чем backend реально перестанет её отдавать.
  const closingSlackIdsRef = useRef(new Set())

  const fetchAll = useCallback(async () => {
    try {
      const [tasksRes, pendingRes] = await Promise.all([
        fetch(`${API_BASE}/api/tasks?entity_type=${entityType}`),
        fetch(`${API_BASE}/api/pending`),
      ])

      if (!tasksRes.ok) throw new Error(`HTTP ${tasksRes.status} (tasks)`)
      if (!pendingRes.ok) throw new Error(`HTTP ${pendingRes.status} (pending)`)

      const tasksJson = await tasksRes.json()
      const pendingJson = await pendingRes.json()

      // Отфильтровываем то, что уже закрыли локально, чтобы карточка не
      // "воскресала" между нажатием кнопки и тем, как бот реально уберёт
      // задачу из tg_tasks (до ~30с).
      const filteredTelegram = tasksJson.telegram.filter(
        (t) => !closingIdsRef.current.has(t.id)
      )

      const stillPresentIds = new Set(tasksJson.telegram.map((t) => t.id))
      for (const id of closingIdsRef.current) {
        if (!stillPresentIds.has(id)) {
          closingIdsRef.current.delete(id)
        }
      }

      // Тот же паттерн фильтрации/самоочистки, но для pending — полная
      // зеркальная копия логики выше, отдельный Set, потому что tasks и
      // pending — разные сущности с разными id-пространствами (хоть
      // формат ключа "{chat_id}_{msg_id}" совпадает, это не одно и то же
      // множество записей, поэтому нельзя переиспользовать один
      // closingIdsRef на оба случая — пересечение id между tg_tasks и
      // tg_pending возможно и ожидаемо, см. main.py про "одно сообщение
      // может быть и pending, и задачей одновременно").
      const filteredPending = pendingJson.pending.filter(
        (p) => !closingPendingIdsRef.current.has(p.id)
      )

      const stillPresentPendingIds = new Set(pendingJson.pending.map((p) => p.id))
      for (const id of closingPendingIdsRef.current) {
        if (!stillPresentPendingIds.has(id)) {
          closingPendingIdsRef.current.delete(id)
        }
      }

      // НОВОЕ: тот же паттерн фильтрации/самоочистки, но для Slack —
      // см. handleSlackClosed ниже. Бот применяет закрытие не за
      // ~15-30с (как Telegram), а в течение одного poll-цикла (до ~5
      // минут) — поэтому карточка может локально оставаться скрытой
      // заметно дольше, чем у Telegram, прежде чем backend реально
      // перестанет её отдавать в /api/tasks.
      const filteredSlack = tasksJson.slack.filter(
        (s) => !closingSlackIdsRef.current.has(s.id)
      )

      const stillPresentSlackIds = new Set(tasksJson.slack.map((s) => s.id))
      for (const id of closingSlackIdsRef.current) {
        if (!stillPresentSlackIds.has(id)) {
          closingSlackIdsRef.current.delete(id)
        }
      }

      setData({ ...tasksJson, telegram: filteredTelegram, slack: filteredSlack })
      setPending(filteredPending)
      setError(null)
      setLastUpdated(new Date())
    } catch (e) {
      setError(e.message || 'Не удалось загрузить данные')
    } finally {
      setLoading(false)
    }
  }, [entityType])

  // НОВОЕ: fetchArchive — отдельный загрузчик для GET /api/archive.
  // Простой, без локальной фильтрации closing-id (архив read-only, в
  // нём не закрывают/не убирают карточки с дашборда — это уже история).
  const fetchArchive = useCallback(async () => {
    setArchiveLoading(true)
    try {
      const res = await fetch(`${API_BASE}/api/archive?limit=200`)
      if (!res.ok) throw new Error(`HTTP ${res.status} (archive)`)
      const json = await res.json()
      setArchive(json)
      setArchiveError(null)
    } catch (e) {
      setArchiveError(e.message || 'Не удалось загрузить архив')
    } finally {
      setArchiveLoading(false)
    }
  }, [])

  useEffect(() => {
    fetchAll()
    const interval = setInterval(fetchAll, POLL_INTERVAL_MS)
    return () => clearInterval(interval)
  }, [fetchAll])

  // НОВОЕ: грузим архив только при переходе на вкладку "Архив" — не
  // держим его в фоновом поллинге, чтобы не плодить лишние запросы к
  // backend на данные, которые не меняются каждые 7 секунд.
  useEffect(() => {
    if (view === 'archive') {
      fetchArchive()
    }
  }, [view, fetchArchive])

  // Вызывается из TaskCard сразу после успешного POST на /close —
  // убирает карточку из UI немедленно и помечает id как "в процессе
  // закрытия", чтобы следующий поллинг не вернул её обратно.
  const handleTaskClosed = useCallback((taskId) => {
    closingIdsRef.current.add(taskId)
    setData((prev) => ({
      ...prev,
      telegram: prev.telegram.filter((t) => t.id !== taskId),
    }))
  }, [])

  // handlePendingRemoved — зеркальная копия handleTaskClosed() выше,
  // только работает с pending/closingPendingIdsRef вместо
  // telegram/closingIdsRef. Вызывается из TaskCard (source=
  // 'telegram-pending') сразу после успешного POST на
  // /api/pending/{id}/remove.
  const handlePendingRemoved = useCallback((pendingId) => {
    closingPendingIdsRef.current.add(pendingId)
    setPending((prev) => prev.filter((p) => p.id !== pendingId))
  }, [])

  // НОВОЕ: handleSlackClosed — зеркальная копия handleTaskClosed() выше,
  // только работает с slack/closingSlackIdsRef вместо
  // telegram/closingIdsRef. Вызывается из TaskCard (source='slack')
  // сразу после успешного POST на /api/slack/{id}/close.
  const handleSlackClosed = useCallback((entityId) => {
    closingSlackIdsRef.current.add(entityId)
    setData((prev) => ({
      ...prev,
      slack: prev.slack.filter((s) => s.id !== entityId),
    }))
  }, [])

  const sortedTelegramTasks = sortTelegram(data.telegram, tgSort)
  const sortedPending = sortTelegram(pending, tgSort)
  const tgList = tgView === 'tasks' ? sortedTelegramTasks : sortedPending

  return (
    <div className="app">
      <header className="header">
        <h1>📋 Дашборд задач</h1>
        <div className="header-meta">
          {/* НОВОЕ: переключатель Доска / Архив. Отдельные кнопки,
              визуально тот же .tab-chip, что уже используется для
              TG_VIEWS (Задачи/Pending) — переиспользуем существующий
              класс вместо нового, чтобы не плодить дублирующий стиль. */}
          <div className="view-tabs">
            {VIEWS.map((v) => (
              <button
                key={v.value}
                className={`tab-chip ${view === v.value ? 'active' : ''}`}
                onClick={() => setView(v.value)}
              >
                {v.label}
              </button>
            ))}
          </div>
          {lastUpdated && view === 'board' && (
            <span className="updated-at">
              Обновлено: {lastUpdated.toLocaleTimeString('ru-RU')}
            </span>
          )}
          {error && view === 'board' && <span className="error-badge">⚠️ {error}</span>}
        </div>
      </header>

      {view === 'board' && (
        <div className="filter-bar">
          <span className="filter-label">Тип в Slack:</span>
          {ENTITY_TYPES.map((t) => (
            <button
              key={t.value}
              className={`filter-chip ${entityType === t.value ? 'active' : ''}`}
              onClick={() => setEntityType(t.value)}
            >
              {t.label}
            </button>
          ))}
        </div>
      )}

      {view === 'board' ? (
        loading ? (
          <div className="loading">Загрузка...</div>
        ) : (
          <div className="board">
            <section className="column">
              <h2 className="column-title">
                <span className="dot tg-dot" /> Telegram
                <span className="count">{tgList.length}</span>
              </h2>

              <div className="tg-controls">
                <div className="tg-view-tabs">
                  {TG_VIEWS.map((v) => (
                    <button
                      key={v.value}
                      className={`tab-chip ${tgView === v.value ? 'active' : ''}`}
                      onClick={() => setTgView(v.value)}
                    >
                      {v.label}
                    </button>
                  ))}
                </div>

                <select
                  className="sort-select"
                  value={tgSort}
                  onChange={(e) => setTgSort(e.target.value)}
                >
                  {TG_SORT_OPTIONS.map((opt) => (
                    <option key={opt.value} value={opt.value}>
                      {opt.label}
                    </option>
                  ))}
                </select>
              </div>

              <div className="cards">
                {tgList.length === 0 && (
                  <p className="empty">
                    {tgView === 'tasks' ? 'Нет активных задач' : 'Нет висящих сообщений'}
                  </p>
                )}
                {tgView === 'tasks' &&
                  sortedTelegramTasks.map((t) => (
                    <TaskCard key={t.id} task={t} source="telegram" onClosed={handleTaskClosed} />
                  ))}
                {tgView === 'pending' &&
                  sortedPending.map((p) => (
                    <TaskCard
                      key={p.id}
                      task={p}
                      source="telegram-pending"
                      onRemoved={handlePendingRemoved}
                    />
                  ))}
              </div>
            </section>

            <section className="column">
              <h2 className="column-title">
                <span className="dot slack-dot" /> Slack
                <span className="count">{data.slack.length}</span>
                <span className="sort-hint">по времени</span>
              </h2>
              <div className="cards">
                {data.slack.length === 0 && (
                  <p className="empty">Нет активных задач</p>
                )}
                {data.slack.map((t) => (
                  <TaskCard key={t.id} task={t} source="slack" onClosed={handleSlackClosed} />
                ))}
              </div>
            </section>
          </div>
        )
      ) : (
        // НОВОЕ: вкладка "Архив" — два столбца, тот же визуальный язык,
        // что и обычная доска (.column / .cards / .card), только карточки
        // рендерятся напрямую здесь, без TaskCard (в архиве нет кнопок
        // закрытия/удаления — это уже history, действовать с ним нечего).
        <div className="board board-archive">
          <section className="column">
            <h2 className="column-title">
              <span className="dot tg-dot" /> Закрытые задачи
              <span className="count">{archive.tasks.length}</span>
            </h2>
            <div className="cards">
              {archiveLoading && <p className="loading">Загрузка...</p>}
              {archiveError && <span className="error-badge">⚠️ {archiveError}</span>}
              {!archiveLoading && archive.tasks.length === 0 && (
                <p className="empty">Архив пуст</p>
              )}
              {archive.tasks.map((t) => (
                <div key={t.key} className="card card-archived">
                  <p className="card-title">{t.task_summary || t.chat_name}</p>
                  <div className="card-meta">
                    <span className="chat-name">{t.chat_name}</span>
                    <span className="time">{timeAgo(t.closed_at)}</span>
                  </div>
                  <div className="archived-via">закрыто: {t.closed_via}</div>
                </div>
              ))}
            </div>
          </section>

          <section className="column">
            <h2 className="column-title">
              <span className="dot tg-dot" /> Убранные pending
              <span className="count">{archive.pending.length}</span>
            </h2>
            <div className="cards">
              {archiveLoading && <p className="loading">Загрузка...</p>}
              {!archiveLoading && archive.pending.length === 0 && (
                <p className="empty">Архив пуст</p>
              )}
              {archive.pending.map((p) => (
                <div key={p.key} className="card card-archived">
                  <p className="card-title">{p.reason || p.name}</p>
                  <div className="card-meta">
                    <span className="chat-name">{p.name}</span>
                    <span className="time">{timeAgo(p.removed_at)}</span>
                  </div>
                  <div className="archived-via">убрано: {p.removed_via}</div>
                </div>
              ))}
            </div>
          </section>

          {/* НОВОЕ: закрытые Slack-сущности. Источник — entities со
              status='closed' через GET /api/archive (поле slack) — без
              отдельной archive-таблицы, см. докстринг в main.py: db.py
              save() никогда не удаляет закрытые сущности, поэтому архив
              для Slack — просто фильтр по существующим данным. */}
          <section className="column">
            <h2 className="column-title">
              <span className="dot slack-dot" /> Закрыто в Slack
              <span className="count">{archive.slack.length}</span>
            </h2>
            <div className="cards">
              {archiveLoading && <p className="loading">Загрузка...</p>}
              {!archiveLoading && archive.slack.length === 0 && (
                <p className="empty">Архив пуст</p>
              )}
              {archive.slack.map((s) => (
                <div key={s.id} className="card card-archived">
                  <p className="card-title">{s.title}</p>
                  <div className="card-meta">
                    <span className="channel">#{s.channel_name || s.channel_id}</span>
                    <span className="time">{timeAgo(s.closed_at)}</span>
                  </div>
                  <div className="archived-via">
                    закрыто: {slackCloseReasonLabel(s.close_reason)}
                  </div>
                </div>
              ))}
            </div>
          </section>
        </div>
      )}
    </div>
  )
}

// НОВОЕ: slackCloseReasonLabel — маппер close_reason → человекочитаемая
// подпись для архивных Slack-карточек. Раньше тут был инлайн-тернарник
// на 2 варианта ('reaction' / всё остальное → "вручную"), но с этой
// сессии у Slack появился третий путь закрытия — 'dashboard' (через
// handle_dashboard_actions() в slack_assistant.py, см. main.py
// close_slack_entity). Старый тернарник заворачивал 'dashboard' в
// "вручную" по ошибке — это технически неверно: "вручную" должно
// означать именно ручную команду/клик в самом Slack (close_reason=
// 'manual'), а закрытие с веб-дашборда — это отдельный, явно другой
// путь, который пользователь должен видеть отдельно.
function slackCloseReasonLabel(closeReason) {
  if (closeReason === 'reaction') return 'реакцией ✅'
  if (closeReason === 'dashboard') return 'с дашборда'
  return 'вручную'
}

// НОВОЕ: timeAgo нужен здесь же, в App.jsx, для рендера архивных
// карточек (см. выше). TaskCard.jsx тоже определяет свою timeAgo —
// это два независимых компонента, дублирование небольшой чистой
// функции без побочных эффектов не создаёт риска расхождения логики,
// поэтому не выносим в общий файл/импорт ради одной 10-строчной функции.
function timeAgo(isoString) {
  if (!isoString) return '—'
  const date = new Date(isoString)
  const diffMs = Date.now() - date.getTime()
  const diffMin = Math.floor(diffMs / 60000)

  if (diffMin < 1) return 'только что'
  if (diffMin < 60) return `${diffMin} мин назад`
  const diffH = Math.floor(diffMin / 60)
  if (diffH < 24) return `${diffH} ч назад`
  const diffD = Math.floor(diffH / 24)
  return `${diffD} дн назад`
}
