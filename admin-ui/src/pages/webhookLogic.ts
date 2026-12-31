import type { UserNotificationInfo } from '../api'

export interface EditorFormState {
  id?: string
  friendlyName: string
  url: string
  enabled: boolean
  enableMultipart: boolean
  groupItems: boolean
  eventIds: string[]
  userIds: string[]
  deviceIds: string[]
  libraryIds: string[]
  userId?: string
  isSelfNotification: boolean
  headersText: string
  clearCustomHeaders: boolean
  existingHeaderNames: string[]
}

export function emptyEditor(): EditorFormState {
  return {
    friendlyName: '',
    url: '',
    enabled: true,
    enableMultipart: true,
    groupItems: true,
    eventIds: ['library.new', 'playback.start', 'playback.stop'],
    userIds: [],
    deviceIds: [],
    libraryIds: [],
    isSelfNotification: false,
    headersText: '',
    clearCustomHeaders: false,
    existingHeaderNames: [],
  }
}

export function fromNotificationInfo(entry: UserNotificationInfo): EditorFormState {
  const mp = (entry.Options?.EnableMultipartFormData ?? 'true').toLowerCase() !== 'false'
  return {
    id: entry.Id,
    friendlyName: entry.FriendlyName || '',
    url: entry.Options?.Url || '',
    enabled: entry.Enabled,
    enableMultipart: mp,
    groupItems: entry.GroupItems,
    eventIds: [...(entry.EventIds || [])],
    userIds: [...(entry.UserIds || [])],
    deviceIds: [...(entry.DeviceIds || [])],
    libraryIds: [...(entry.LibraryIds || [])],
    userId: entry.UserId,
    isSelfNotification: entry.IsSelfNotification ?? false,
    headersText: '',
    clearCustomHeaders: false,
    existingHeaderNames: [...(entry.CustomHeaderNames || [])],
  }
}

function parseHeadersText(text: string): { headers?: Record<string, string>; error?: string } {
  const lines = text
    .split('\n')
    .map(line => line.trim())
    .filter(line => line.length > 0)
  if (lines.length === 0) return {}
  const headers: Record<string, string> = {}
  for (const line of lines) {
    const idx = line.indexOf(':')
    if (idx <= 0) {
      return { error: `请求头格式错误（应为 Header-Name: value）：${line}` }
    }
    const key = line.slice(0, idx).trim()
    const val = line.slice(idx + 1).trim()
    if (!key) {
      return { error: `请求头名称不能为空：${line}` }
    }
    headers[key] = val
  }
  return { headers }
}

export function buildNotificationPayload(form: EditorFormState): { payload?: UserNotificationInfo; error?: string } {
  const url = form.url.trim()
  if (!url) return { error: '请填写目标 URL' }
  if (!/^https?:\/\//i.test(url)) {
    return { error: '目标 URL 必须以 http:// 或 https:// 开头' }
  }
  if (form.deviceIds.some(id => !id.trim())) return { error: '设备 ID 不能为空，请填写或明确移除该限制' }
  const parsedHeaders = form.clearCustomHeaders ? {} : parseHeadersText(form.headersText)
  if (parsedHeaders.error) return { error: parsedHeaders.error }

  const payload: UserNotificationInfo = {
    NotifierKey: 'webhooks',
    FriendlyName: form.friendlyName.trim() || 'Webhook',
    Id: form.id,
    Enabled: form.enabled,
    UserIds: form.userIds,
    DeviceIds: form.deviceIds.map(id => id.trim()),
    LibraryIds: form.libraryIds,
    EventIds: form.eventIds,
    UserId: form.userId,
    IsSelfNotification: form.isSelfNotification,
    GroupItems: form.groupItems,
    Options: {
      Url: url,
      EnableMultipartFormData: form.enableMultipart ? 'true' : 'false',
    },
  }
  if (form.clearCustomHeaders) {
    payload.ClearCustomHeaders = true
  } else if (parsedHeaders.headers && Object.keys(parsedHeaders.headers).length > 0) {
    payload.CustomHeaders = parsedHeaders.headers
  }
  return { payload }
}

export function compactUserId(id: string) {
  return id.replace(/-/g, '').toLowerCase()
}

export function toggleWebhookUser(ids: string[], id: string) {
  const key = compactUserId(id)
  const remaining = ids.filter(value => compactUserId(value) !== key)
  return remaining.length === ids.length ? [...ids, key] : remaining
}

export function webhookScope(form: EditorFormState, users: ReadonlyMap<string, string>) {
  const missingUserIds = form.userIds.filter(id => !users.has(compactUserId(id)))
  const owner = form.userId ? users.get(compactUserId(form.userId)) || form.userId : '当前用户'
  return {
    missingUserIds,
    owner,
    userSummary: form.isSelfNotification ? `仅通知所有者（${owner}）`
      : form.userIds.length ? `限定 ${form.userIds.length} 位用户` : '全部用户',
    deviceSummary: form.deviceIds.length ? `限定 ${form.deviceIds.length} 台设备` : '全部设备',
  }
}
