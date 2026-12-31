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
// Replace the whole window from one file snapshot, including equal lines.
export async function fetchLogTail(
  read: (start: number, limit: number) => Promise<{ Items: string[]; TotalRecordCount: number }>,
  limit: number,
  previousTotal = 0,
) {
  // The API only supports StartIndex/Limit. Leave room for appends during a
  // read. If the window moved (including truncation), reposition and reread.
  let start = Math.max(0, previousTotal - limit)
  const size = limit + 256
  for (let attempt = 0; attempt < 3; attempt++) {
    const { Items: lines, TotalRecordCount: total } = await read(start, size)
    if (!Number.isSafeInteger(total) || total < 0 || !Array.isArray(lines)
      || lines.length !== Math.min(size, Math.max(0, total - start))
      || !lines.every(line => typeof line === 'string')) {
      throw new Error('日志尾部响应不完整')
    }
    const offset = Math.max(0, total - limit)
    if (offset >= start && total <= start + size) return { lines: lines.slice(offset - start), total }
    start = offset
  }
  throw new Error('日志文件变化过快，未能读取完整尾部')
}
