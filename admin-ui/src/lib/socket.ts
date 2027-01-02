import { retryDelay, transient } from './httpError.js'

function closeSocket(ws: WebSocket) {
  if (ws.readyState === WebSocket.CONNECTING) {
    ws.onopen = () => ws.close()
    ws.onmessage = null
    ws.onerror = null
    ws.onclose = null
  } else {
    ws.close()
  }
}

export type SocketStatus = 'connecting' | 'live' | 'waiting' | 'paused' | 'hidden'

interface SocketOptions {
  url: () => string
  probe: () => Promise<unknown>
  state: (status: SocketStatus, reason?: string) => void
  opened: (reconnect: boolean) => void
  message: (data: string) => void
}

// HTTP probes cannot detect upgrade-only failures. Keep the budget across
// short-lived connections and visibility changes, even when probes succeed.
export function watchSocket(options: SocketOptions) {
  let current: WebSocket | undefined
  let timer: number | undefined
  let failures = 0
  let stopped = false
  let paused = false
  let retryAt = 0
  let revision = 0
  let attempted = false

  function disconnect() {
    revision++
    window.clearTimeout(timer)
    const previous = current
    current = undefined
    if (previous) closeSocket(previous)
  }

  function pause(reason: string) {
    paused = true
    options.state('paused', reason)
  }

  function schedule() {
    if (stopped || paused || document.hidden) return
    const wait = retryAt - Date.now()
    if (wait > 0) {
      options.state('waiting')
      timer = window.setTimeout(schedule, Math.min(wait, 2_147_483_647))
      return
    }
    options.state('connecting')
    const reconnect = attempted
    attempted = true
    let ws: WebSocket
    try {
      ws = new WebSocket(options.url())
    } catch (error) {
      pause(error instanceof Error ? error.message : '实时连接不可用')
      return
    }
    current = ws
    let openedAt: number | undefined
    ws.onopen = () => {
      if (current !== ws) return
      openedAt = performance.now()
      options.state('live')
      options.opened(reconnect)
    }
    ws.onmessage = event => {
      if (current === ws) options.message(String(event.data))
    }
    ws.onerror = () => {
      if (current === ws && ws.readyState === WebSocket.OPEN) ws.close()
    }
    ws.onclose = async event => {
      if (current !== ws) return
      current = undefined
      if (openedAt !== undefined && performance.now() - openedAt >= 10_000) failures = 0
      const seq = ++revision
      failures++
      options.state('waiting')
      let cause: unknown
      try {
        await options.probe()
      } catch (error) {
        if (revision !== seq) return
        if (!transient(error)) return pause(error instanceof Error ? error.message : '探测失败')
        cause = error
      }
      if (revision !== seq) return
      if ([1002, 1003, 1007, 1008, 1009, 4001, 4003, 4004].includes(event.code)) {
        return pause('服务器拒绝实时连接')
      }
      if (failures >= 6) return pause('实时连接连续失败')
      retryAt = Date.now() + retryDelay(failures, cause)
      schedule()
    }
  }

  function visibility() {
    if (paused || stopped) return
    if (document.hidden) {
      disconnect()
      options.state('hidden')
    } else if (!current) schedule()
  }
  document.addEventListener('visibilitychange', visibility)
  visibility()
  return {
    retry() {
      if (stopped || !paused) return
      paused = false
      failures = retryAt = 0
      visibility()
    },
    stop() {
      stopped = true
      disconnect()
      document.removeEventListener('visibilitychange', visibility)
    },
  }
}
