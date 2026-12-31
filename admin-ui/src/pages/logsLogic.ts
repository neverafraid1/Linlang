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
