export function parseLogStreamMessage(raw: string): string[] {
  try {
    const message = JSON.parse(raw) as { MessageType?: string; Data?: { Lines?: unknown } }
    return message.MessageType === 'LogLines' && Array.isArray(message.Data?.Lines)
      ? message.Data.Lines.filter((line): line is string => typeof line === 'string')
      : []
  } catch {
    return []
  }
}

export function utcDay(now = Date.now()) {
  return new Date(now).toISOString().slice(0, 10)
}

export function isActiveLogFile(name: string, day = utcDay()) {
  return name === 'linlangserver.log' || name === `linlangserver.log.${day}`
}

// A pinned historical file stays selected. For live viewers, prefer the dated
// file even when yesterday's file still heads the directory listing.
export function logSelection(files: readonly { Name: string }[], day: string, pinned: string | null) {
  if (pinned && files.some(file => file.Name === pinned)) return { name: pinned, waiting: false }
  const dated = files.find(file => file.Name === `linlangserver.log.${day}`)
  const active = dated ?? files.find(file => isActiveLogFile(file.Name, day))
  const waiting = !active || (!dated && files.some(file => file.Name.startsWith('linlangserver.log.')))
  return { name: active?.Name ?? files[0]?.Name ?? '', waiting }
}

export const LOG_FLUSH_WINDOW_MS = 350

// Non-blocking tracing_appender writes can flush slightly after the WS broadcast.
// Schedule at most one trailing recheck when a broadcast arrived during sync or within
// LOG_FLUSH_WINDOW_MS before sync started, then converge to 0 timers when idle.
export function resolveTrailingLogSyncDelay(params: {
  pending: boolean
  failed: boolean
  retryWaitMs: number
  lastBroadcastAt: number
  syncStartedAt: number
  recheckedBroadcastAt: number
}): { delay: number | null; nextRecheckedBroadcastAt: number } {
  const { pending, failed, retryWaitMs, lastBroadcastAt, syncStartedAt, recheckedBroadcastAt } = params
  if (failed) {
    return { delay: pending ? retryWaitMs : null, nextRecheckedBroadcastAt: recheckedBroadcastAt }
  }
  if (pending) {
    return {
      delay: lastBroadcastAt >= syncStartedAt ? LOG_FLUSH_WINDOW_MS : 0,
      nextRecheckedBroadcastAt: recheckedBroadcastAt,
    }
  }
  if (
    lastBroadcastAt > 0 &&
    syncStartedAt - lastBroadcastAt < LOG_FLUSH_WINDOW_MS &&
    recheckedBroadcastAt !== lastBroadcastAt
  ) {
    return {
      delay: LOG_FLUSH_WINDOW_MS,
      nextRecheckedBroadcastAt: lastBroadcastAt,
    }
  }
  return {
    delay: null,
    nextRecheckedBroadcastAt: lastBroadcastAt > 0 ? lastBroadcastAt : recheckedBroadcastAt,
  }
}

// A broadcast has no offset and may precede the non-blocking file write.
// Issue a single Tail=true&Limit=N read so the backend scans the file once
// and returns the bounded trailing window alongside TotalRecordCount.
export async function fetchLogTail(
  read: (limit: number) => Promise<{ Items: string[]; TotalRecordCount: number }>,
  limit: number,
) {
  const { Items: lines, TotalRecordCount: total } = await read(limit)
  if (!Number.isSafeInteger(total) || total < 0 || !Array.isArray(lines)
    || lines.length > limit || lines.length > total
    || (total > 0 && limit > 0 && lines.length === 0)
    || !lines.every(line => typeof line === 'string')) {
    throw new Error('日志尾部响应不完整')
  }
  return { lines, total }
}
