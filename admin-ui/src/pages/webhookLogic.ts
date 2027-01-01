import type { UserNotificationInfo } from '../api'

export type NotificationChannel = 'webhooks' | 'telegram'
export type TelegramImageMode = 'backdrop_first' | 'poster_first' | 'text_only'

export const WEBHOOK_NOTIFIER_KEY = 'webhooks' as const
export const TELEGRAM_NOTIFIER_KEY = 'telegram' as const
export const TELEGRAM_SERVICE_NAME = 'Telegram'
export const TELEGRAM_PLUGIN_ID = 'f4b9e6a2-7c31-4d8e-9a52-1b6e4c8d3f01'
export const TELEGRAM_SETUP_MODULE_URL = 'web/configurationpage?name=telegrameditorjs'
export const DEFAULT_TELEGRAM_API_BASE_URL = 'https://api.telegram.org'
export const WEBHOOK_DEFAULT_EVENTS = ['library.new', 'playback.start', 'playback.stop'] as const
export const ARCHIVE_EVENTS = {
  'archive.washed': '洗版升级',
  'archive.needs_confirmation': '归档待确认',
} as const
export const TELEGRAM_RECOMMENDED_EVENTS = ['library.new', 'scheduledtasks.failed', 'user.authenticationfailed'] as const
export const TELEGRAM_IMAGE_MODE_LABELS: Record<TelegramImageMode, string> = {
  backdrop_first: '横版背景图优先',
  poster_first: '竖版海报优先',
  text_only: '仅文字',
}

export interface EditorFormState {
  id?: string
  notifierKey: NotificationChannel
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
  botToken: string
  hasBotToken: boolean
  originalApiBaseUrl: string
  chatId: string
  messageThreadId: string
  apiBaseUrl: string
  imageMode: TelegramImageMode
  disableNotification: boolean
  debounceSeconds: string
  maxBatchSeconds: string
  editWindowMinutes: string
  bulkDigestThreshold: string
}

export function isTelegramNotifier(notifierKey?: string | null): boolean {
  return (notifierKey ?? '').trim().toLowerCase() === TELEGRAM_NOTIFIER_KEY
}

export function normalizeTelegramImageMode(raw?: string | null): TelegramImageMode {
  return raw === 'poster_first' || raw === 'text_only' ? raw : 'backdrop_first'
}

function parseApiBaseUrl(value: string): URL | undefined {
  try {
    return new URL(value)
  } catch {
    return undefined
  }
}

export function normalizeTelegramApiBaseUrl(raw?: string | null): string {
  const trimmed = (raw ?? '').trim()
  if (!trimmed) return DEFAULT_TELEGRAM_API_BASE_URL
  return (parseApiBaseUrl(trimmed)?.href ?? trimmed).replace(/\/+$/, '')
}

export function isTelegramApiBaseUrlChanged(
  form: Pick<EditorFormState, 'id' | 'hasBotToken' | 'apiBaseUrl' | 'originalApiBaseUrl'>,
): boolean {
  return Boolean(form.id)
    && normalizeTelegramApiBaseUrl(form.apiBaseUrl) !== normalizeTelegramApiBaseUrl(form.originalApiBaseUrl)
}

export function emptyEditor(): EditorFormState {
  return {
    notifierKey: WEBHOOK_NOTIFIER_KEY,
    friendlyName: '',
    url: '',
    enabled: true,
    enableMultipart: true,
    groupItems: true,
    eventIds: [...WEBHOOK_DEFAULT_EVENTS],
    userIds: [],
    deviceIds: [],
    libraryIds: [],
    userId: undefined,
    isSelfNotification: false,
    headersText: '',
    clearCustomHeaders: false,
    existingHeaderNames: [],
    botToken: '',
    hasBotToken: false,
    originalApiBaseUrl: '',
    chatId: '',
    messageThreadId: '',
    apiBaseUrl: '',
    imageMode: 'backdrop_first',
    disableNotification: false,
    debounceSeconds: '30',
    maxBatchSeconds: '180',
    editWindowMinutes: '15',
    bulkDigestThreshold: '5',
  }
}

export function emptyTelegramEditor(): EditorFormState {
  return {
    ...emptyEditor(),
    notifierKey: TELEGRAM_NOTIFIER_KEY,
    eventIds: [...TELEGRAM_RECOMMENDED_EVENTS],
  }
}

export function switchEditorChannel(form: EditorFormState, channel: NotificationChannel): EditorFormState {
  if (form.id || form.notifierKey === channel) return form
  const defaults = form.notifierKey === TELEGRAM_NOTIFIER_KEY ? TELEGRAM_RECOMMENDED_EVENTS : WEBHOOK_DEFAULT_EVENTS
  const usesDefaults = form.eventIds.length === defaults.length && defaults.every(id => form.eventIds.includes(id))
  const next = channel === TELEGRAM_NOTIFIER_KEY ? emptyTelegramEditor() : emptyEditor()
  return {
    ...next,
    friendlyName: form.friendlyName,
    enabled: form.enabled,
    groupItems: form.groupItems,
    userIds: form.userIds,
    deviceIds: form.deviceIds,
    libraryIds: form.libraryIds,
    userId: form.userId,
    isSelfNotification: form.isSelfNotification,
    eventIds: usesDefaults ? next.eventIds : form.eventIds,
  }
}

export function fromNotificationInfo(entry: UserNotificationInfo): EditorFormState {
  const telegram = isTelegramNotifier(entry.NotifierKey)
  const defaults = telegram ? emptyTelegramEditor() : emptyEditor()
  const form = {
    ...defaults,
    id: entry.Id,
    friendlyName: entry.FriendlyName || '',
    enabled: entry.Enabled,
    groupItems: entry.GroupItems,
    eventIds: [...(entry.EventIds || [])],
    userIds: [...(entry.UserIds || [])],
    deviceIds: [...(entry.DeviceIds || [])],
    libraryIds: [...(entry.LibraryIds || [])],
    userId: entry.UserId,
    isSelfNotification: entry.IsSelfNotification ?? false,
  }
  const options = entry.Options
  if (!telegram) {
    return {
      ...form,
      url: options?.Url || '',
      enableMultipart: (options?.EnableMultipartFormData ?? 'true').toLowerCase() !== 'false',
      existingHeaderNames: [...(entry.CustomHeaderNames || [])],
    }
  }
  const originalApiBaseUrl = normalizeTelegramApiBaseUrl(options?.ApiBaseUrl)
  return {
    ...form,
    hasBotToken: Boolean(entry.HasBotToken),
    originalApiBaseUrl,
    apiBaseUrl: originalApiBaseUrl === DEFAULT_TELEGRAM_API_BASE_URL ? '' : originalApiBaseUrl,
    chatId: options?.ChatId ?? '',
    messageThreadId: options?.MessageThreadId ?? '',
    imageMode: normalizeTelegramImageMode(options?.ImageMode),
    disableNotification: options?.DisableNotification === 'true',
    debounceSeconds: options?.DebounceSeconds ?? defaults.debounceSeconds,
    maxBatchSeconds: options?.MaxBatchSeconds ?? defaults.maxBatchSeconds,
    editWindowMinutes: options?.EditWindowMinutes ?? defaults.editWindowMinutes,
    bulkDigestThreshold: options?.BulkDigestThreshold ?? defaults.bulkDigestThreshold,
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

function sharedNotificationFields(form: EditorFormState) {
  return {
    Id: form.id,
    Enabled: form.enabled,
    UserIds: form.userIds,
    DeviceIds: form.deviceIds.map(id => id.trim()),
    LibraryIds: form.libraryIds,
    EventIds: form.eventIds,
    UserId: form.userId,
    IsSelfNotification: form.isSelfNotification,
    GroupItems: form.groupItems,
  }
}

function validatedTelegramApiBaseUrl(raw: string): string | undefined {
  const value = raw.trim()
  if (!value) return DEFAULT_TELEGRAM_API_BASE_URL
  // URL parsing discards empty userinfo and resolves parent segments, so check the raw input first.
  if (/[\p{Cc}\\?#]/u.test(value)) return undefined
  const authority = /^https:\/\/([^/]+)/i.exec(value)?.[1]
  if (!authority || authority.includes('@')) return undefined
  if (/\/(?:\.|%2e){2}(?:\/|$)/i.test(value)) return undefined
  const parsed = parseApiBaseUrl(value)
  if (!parsed || parsed.protocol !== 'https:' || !parsed.hostname || parsed.search || parsed.hash) return undefined
  return parsed.href.replace(/\/+$/, '')
}

function telegramId(value: string, kind: 'chat' | 'topic'): string | undefined {
  if (kind === 'chat' && /^@[A-Za-z][A-Za-z0-9_]{3,63}$/.test(value)) return value
  if (!/^-?[0-9]+$/.test(value)) return undefined
  const id = BigInt(value)
  if (id === 0n || id < -9223372036854775808n || id > 9223372036854775807n) return undefined
  if (kind === 'topic' && id < 0n) return undefined
  return id.toString()
}

function boundedDecimal(value: string, min: number, max: number): number | undefined {
  if (!/^[0-9]+$/.test(value)) return undefined
  const parsed = Number(value)
  return parsed >= min && parsed <= max ? parsed : undefined
}

type PayloadResult = { payload?: UserNotificationInfo; error?: string }

function buildTelegramPayload(form: EditorFormState): PayloadResult {
  const apiBaseUrl = validatedTelegramApiBaseUrl(form.apiBaseUrl)
  if (!apiBaseUrl) {
    return { error: 'API 反代地址必须是有效的 HTTPS 地址，不能包含用户信息、查询参数、片段或上级路径' }
  }
  const botToken = form.botToken.trim()
  if (!botToken) {
    if (!form.id || !form.hasBotToken) return { error: '请填写 Telegram Bot Token' }
    if (isTelegramApiBaseUrlChanged(form)) return { error: '修改 API 地址后必须重新填写 Bot Token' }
  } else if (botToken.length > 256 || !/^[0-9]{5,20}:[A-Za-z0-9_-]{20,}$/.test(botToken)) {
    return { error: 'Telegram Bot Token 格式无效，请检查从 @BotFather 获取的完整令牌' }
  }

  const chat = form.chatId.trim()
  if (!chat) return { error: '请填写 Chat ID' }
  const chatId = telegramId(chat, 'chat')
  if (!chatId) return { error: 'Chat ID 必须为非零的 64 位整数或有效的 @频道用户名' }
  const topic = form.messageThreadId.trim()
  const messageThreadId = telegramId(topic, 'topic')
  if (topic && !messageThreadId) return { error: '话题 ID 必须为正的 64 位整数' }

  const debounce = boundedDecimal(form.debounceSeconds, 5, 300)
  if (debounce === undefined) return { error: '防抖静默时间必须为 5 到 300 之间的整数' }
  const maxBatch = boundedDecimal(form.maxBatchSeconds, 15, 900)
  if (maxBatch === undefined || maxBatch < debounce) {
    return { error: '单批最大等待时间必须为 15 到 900 之间的整数，且不能小于防抖静默时间' }
  }
  const editWindow = boundedDecimal(form.editWindowMinutes, 0, 60)
  if (editWindow === undefined) return { error: '原地编辑窗口必须为 0 到 60 之间的整数' }
  const threshold = boundedDecimal(form.bulkDigestThreshold, 0, 50)
  if (threshold === undefined || threshold === 1) return { error: '跨片折叠阈值必须为 0 或 2 到 50 之间的整数' }

  const payload: UserNotificationInfo = {
    NotifierKey: TELEGRAM_NOTIFIER_KEY,
    ServiceName: TELEGRAM_SERVICE_NAME,
    PluginId: TELEGRAM_PLUGIN_ID,
    SetupModuleUrl: TELEGRAM_SETUP_MODULE_URL,
    FriendlyName: form.friendlyName.trim() || TELEGRAM_SERVICE_NAME,
    ...sharedNotificationFields(form),
    CustomHeaders: {},
    Options: {
      ChatId: chatId,
      ApiBaseUrl: apiBaseUrl,
      ImageMode: form.imageMode,
      DisableNotification: String(form.disableNotification),
      DebounceSeconds: String(debounce),
      MaxBatchSeconds: String(maxBatch),
      EditWindowMinutes: String(editWindow),
      BulkDigestThreshold: String(threshold),
    },
  }
  if (messageThreadId) payload.Options.MessageThreadId = messageThreadId
  if (botToken) payload.BotToken = botToken
  return { payload }
}

export function buildNotificationPayload(form: EditorFormState): PayloadResult {
  const telegram = form.notifierKey === TELEGRAM_NOTIFIER_KEY
  const url = form.url.trim()
  if (!telegram && !url) return { error: '请填写目标 URL' }
  if (!telegram && !/^https?:\/\//i.test(url)) {
    return { error: '目标 URL 必须以 http:// 或 https:// 开头' }
  }
  if (form.deviceIds.some(id => !id.trim())) return { error: '设备 ID 不能为空，请填写或明确移除该限制' }
  if (telegram) return buildTelegramPayload(form)

  const parsedHeaders = form.clearCustomHeaders ? {} : parseHeadersText(form.headersText)
  if (parsedHeaders.error) return { error: parsedHeaders.error }

  const payload: UserNotificationInfo = {
    NotifierKey: WEBHOOK_NOTIFIER_KEY,
    FriendlyName: form.friendlyName.trim() || 'Webhook',
    ...sharedNotificationFields(form),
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
