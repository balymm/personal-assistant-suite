import { useState } from 'react'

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

function priorityColor(priority) {
  if (priority >= 4) return '#e5484d'
  if (priority >= 2) return '#f5a524'
  return '#8e8e93'
}

const ENTITY_TYPE_LABELS = {
  task: 'Задача',
  question: 'Вопрос',
  decision: 'Решение',
  risk: 'Риск',
  reminder: 'Напоминание',
}

const STATUS_LABELS = {
  open: 'Открыто',
  probably_done: 'Возможно выполнено',
}

// Базовый URL backend'а — тот же, что используется в App.jsx для всех
// остальных запросов (/api/tasks, /api/pending).
const API_BASE = 'https://assistant-relq.onrender.com'

// onClosed — опциональный callback из родителя (App.jsx), чтобы убрать
// карточку из списка сразу после успешного закрытия, не дожидаясь
// следующего полного рефетча /api/tasks. НОВОЕ: используется и для
// Telegram (source='telegram', handleClose → /api/tasks/.../close), и
// для Slack (source='slack', handleCloseSlack → /api/slack/.../close) —
// оба пути вызывают один и тот же проп, App.jsx сам решает, в какой Set
// (closingIdsRef / closingSlackIdsRef) добавить id, см. App.jsx.
//
// onRemoved — аналогичный callback, но для pending-карточек.
// Вызывается после успешного POST на /api/pending/{id}/remove, чтобы
// App.jsx мог убрать карточку из UI оптимистично, тем же паттерном,
// что и onClosed для задач (см. handlePendingRemoved в App.jsx).
export default function TaskCard({ task, source, onClosed, onRemoved }) {
  const [closing, setClosing] = useState(false)
  const [closeError, setCloseError] = useState(null)

  const [removing, setRemoving] = useState(false)
  const [removeError, setRemoveError] = useState(null)

  async function handleClose() {
    if (closing) return
    setClosing(true)
    setCloseError(null)

    try {
      const res = await fetch(`${API_BASE}/api/tasks/${encodeURIComponent(task.id)}/close`, {
        method: 'POST',
      })

      if (!res.ok) {
        const data = await res.json().catch(() => ({}))
        throw new Error(data.detail || `Ошибка ${res.status}`)
      }

      // Реальное закрытие на стороне бота произойдёт в течение ~15-30с
      // (см. dashboard_commands_loop в userbot.py) — здесь просто убираем
      // карточку из UI оптимистично, не дожидаясь, пока бот фактически
      // обработает команду из очереди tg_dashboard_actions.
      if (onClosed) onClosed(task.id)
    } catch (err) {
      setCloseError(err.message || 'Не удалось закрыть задачу')
      setClosing(false)
    }
  }

  // НОВОЕ: handleRemovePending — полный аналог handleClose() выше, но
  // дёргает POST /api/pending/{id}/remove (см. main.py, эндпоинт
  // remove_pending). Та же логика "применится не мгновенно, бот
  // подхватит из tg_dashboard_actions в течение ~15-30с" — поэтому
  // карточка убирается из UI оптимистично сразу после успешного ответа
  // сервера, а не после реального удаления строки в tg_pending.
  async function handleRemovePending() {
    if (removing) return
    setRemoving(true)
    setRemoveError(null)

    try {
      const res = await fetch(`${API_BASE}/api/pending/${encodeURIComponent(task.id)}/remove`, {
        method: 'POST',
      })

      if (!res.ok) {
        const data = await res.json().catch(() => ({}))
        throw new Error(data.detail || `Ошибка ${res.status}`)
      }

      if (onRemoved) onRemoved(task.id)
    } catch (err) {
      setRemoveError(err.message || 'Не удалось убрать pending')
      setRemoving(false)
    }
  }

  // НОВОЕ: handleCloseSlack — тот же паттерн, что handleClose()/
  // handleRemovePending() выше, но дёргает POST /api/slack/{id}/close
  // (см. main.py, эндпоинт close_slack_entity). ВАЖНО отличие в сроке:
  // Slack-бот применяет команду не за ~15-30с, как Telegram, а в
  // течение одного poll-цикла (до ~5 минут, POLL_INTERVAL по
  // умолчанию 300с) — потому что у него нет отдельного частого цикла
  // команд, как dashboard_commands_loop у userbot.py. Карточка всё
  // равно убирается из UI оптимистично сразу после успешного ответа
  // сервера — тот же UX, что и у Telegram, просто реальное закрытие в
  // Slack произойдёт позже, чем сама эта анимация подсказывает.
  async function handleCloseSlack() {
    if (closing) return
    setClosing(true)
    setCloseError(null)

    try {
      const res = await fetch(`${API_BASE}/api/slack/${encodeURIComponent(task.id)}/close`, {
        method: 'POST',
      })

      if (!res.ok) {
        const data = await res.json().catch(() => ({}))
        throw new Error(data.detail || `Ошибка ${res.status}`)
      }

      if (onClosed) onClosed(task.id)
    } catch (err) {
      setCloseError(err.message || 'Не удалось закрыть сущность')
      setClosing(false)
    }
  }

  // ── Telegram: подтверждённая задача (tg_tasks) ──────────────────────────
  if (source === 'telegram') {
    return (
      <div className="card">
        <div className="card-top">
          <span className="badge badge-tg">Telegram</span>
          <span
            className="priority-dot"
            style={{ background: priorityColor(task.priority) }}
            title={`Приоритет: ${task.priority.toFixed(1)}`}
          />
        </div>
        <p className="card-title">{task.title}</p>
        <div className="card-meta">
          <span className="chat-name">{task.chat_name}</span>
          <span className="time">{timeAgo(task.msg_date || task.created_at)}</span>
        </div>

        <div className="card-actions">
          <button className="close-btn" onClick={handleClose} disabled={closing}>
            {closing ? 'Закрываю…' : '✓ Закрыть задачу'}
          </button>
          {closeError && <span className="close-error">{closeError}</span>}
        </div>
      </div>
    )
  }

  // ── Telegram: pending (tg_pending) ──────────────────────────────────────
  // Основной путь закрытия остаётся прежним и приоритетным: pending
  // закрывается сам, когда отвечаешь в чате (on_outgoing →
  // state_remove_chat в userbot.py). НОВОЕ: кнопка "✕ Убрать" — это
  // дополнительный осознанный путь с дашборда (principled exception, не
  // оверрайд старого правила — см. докстринг remove_pending в main.py).
  // Если ты убрал pending с сайта, а потом всё равно ответил в чате —
  // бот просто не найдёт такой ключ и пройдёт тихо, без ошибки.
  if (source === 'telegram-pending') {
    return (
      <div className="card card-pending">
        <div className="card-top">
          <span className="badge badge-pending">Pending</span>
          <span
            className="priority-dot"
            style={{ background: priorityColor(task.priority) }}
            title={`Приоритет: ${task.priority.toFixed(1)}`}
          />
        </div>
        <p className="card-title">{task.reason || task.name}</p>
        <div className="card-meta">
          <span className="chat-name">{task.name}</span>
          <span className="time">{timeAgo(task.msg_date || task.created_at)}</span>
        </div>

        <div className="card-actions">
          <button className="remove-btn" onClick={handleRemovePending} disabled={removing}>
            {removing ? 'Убираю…' : '✕ Убрать'}
          </button>
          {removeError && <span className="close-error">{removeError}</span>}
        </div>
      </div>
    )
  }

  // ── Slack ────────────────────────────────────────────────────────────────
  return (
    <div className="card">
      <div className="card-top">
        <span className="badge badge-slack">Slack</span>
        <span className="type-pill">{ENTITY_TYPE_LABELS[task.entity_type] || task.entity_type}</span>
      </div>
      <p className="card-title">{task.title}</p>
      <div className="card-meta">
        {/* ФИКС: показываем человекочитаемое channel_name (приходит из
            backend через JOIN с таблицей channels). Если для этого
            channel_id ещё нет записи в channels — channel_name будет
            null, тогда падаем обратно на сырой channel_id, чтобы карточка
            не осталась без подписи канала вообще. */}
        <span className="channel">#{task.channel_name || task.channel_id}</span>
        <span className="time">{timeAgo(task.created_at)}</span>
      </div>
      {task.status === 'probably_done' && (
        <div className="status-flag">{STATUS_LABELS[task.status]}</div>
      )}
      {task.due_text && <div className="due-text">⏰ {task.due_text}</div>}

      {/* НОВОЕ: кнопка закрытия для Slack-сущностей — Slack CRUD.
          Тот же визуальный язык, что .close-btn у Telegram-задач, но
          подпись отличается: "применится в течение ~5 минут" вместо
          "~30 секунд", потому что Slack-бот разбирает очередь внутри
          run_poll_cycle() (POLL_INTERVAL=300с), а не в отдельном
          частом цикле, как dashboard_commands_loop у Telegram. */}
      <div className="card-actions">
        <button className="close-btn" onClick={handleCloseSlack} disabled={closing}>
          {closing ? 'Закрываю…' : '✓ Закрыть'}
        </button>
        {closeError && <span className="close-error">{closeError}</span>}
      </div>
    </div>
  )
}
