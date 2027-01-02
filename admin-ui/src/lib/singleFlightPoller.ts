import { retryDelay, transient } from './httpError.js'

// Keep at most one trailing refresh, including when several events arrive during a slow GET.
export function createSingleFlightPoller(read: (surfaceError: boolean) => Promise<void>, delay = 5000) {
  let timer: ReturnType<typeof setTimeout> | undefined
  let running = false
  let queued: boolean | undefined
  let paused = false
  let failures = 0
  let retryAt = 0
  let polling = false
  let active = false
  let listening = false

  function isDocumentHidden() {
    return typeof document !== 'undefined' && document.visibilityState === 'hidden'
  }

  function schedule() {
    clearTimeout(timer)
    timer = undefined
    if (active && polling && !paused && !running && !isDocumentHidden()) {
      timer = setTimeout(() => refresh(false), Math.min(2_147_483_647, Math.max(delay, retryAt - Date.now())))
    }
  }

  function onVisibilityChange() {
    if (!active) return
    if (isDocumentHidden()) {
      clearTimeout(timer)
      timer = undefined
    } else if (polling) {
      refresh(false)
    }
  }

  function attachVisibilityListener() {
    if (
      listening ||
      typeof document === 'undefined' ||
      typeof document.addEventListener !== 'function'
    ) {
      return
    }
    document.addEventListener('visibilitychange', onVisibilityChange)
    listening = true
  }

  function detachVisibilityListener() {
    if (
      !listening ||
      typeof document === 'undefined' ||
      typeof document.removeEventListener !== 'function'
    ) {
      return
    }
    document.removeEventListener('visibilitychange', onVisibilityChange)
    listening = false
  }

  function refresh(surfaceError = false) {
    if (!active) return
    if (surfaceError) {
      paused = false
      failures = retryAt = 0
    }
    if (paused) return
    if (!surfaceError && retryAt > Date.now()) {
      schedule()
      return
    }
    if (running) {
      queued = surfaceError || queued === true
      return
    }
    clearTimeout(timer)
    timer = undefined
    running = true
    void executeRead()

    async function executeRead() {
      try {
        await read(surfaceError)
        failures = retryAt = 0
      } catch (error) {
        paused = !transient(error) || ++failures >= 4
        if (!paused) retryAt = Date.now() + retryDelay(failures, error)
      } finally {
        running = false
        const next = queued
        queued = undefined
        const waitForVisibility = next === false && polling && isDocumentHidden()
        if (next !== undefined && !waitForVisibility) refresh(next)
        else schedule()
      }
    }
  }

  return {
    refresh,
    start(immediate = true) {
      active = true
      attachVisibilityListener()
      if (immediate) refresh(true)
      else schedule()
    },
    setPolling(enabled: boolean) {
      polling = enabled
      schedule()
    },
    stop() {
      active = false
      queued = undefined
      clearTimeout(timer)
      timer = undefined
      detachVisibilityListener()
    },
  }
}
