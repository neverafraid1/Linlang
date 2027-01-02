import test from 'node:test'
import assert from 'node:assert/strict'
import {
  buildNotificationPayload, compactUserId, emptyEditor, fromNotificationInfo, isWebhookUrlChangedWithHeaders,
  toggleWebhookUser, webhookScope, emptyTelegramEditor, isTelegramApiBaseUrlChanged, isTelegramNotifier,
  normalizeTelegramApiBaseUrl, normalizeTelegramImageMode, switchEditorChannel, TELEGRAM_RECOMMENDED_EVENTS,
  WEBHOOK_DEFAULT_EVENTS, type EditorFormState,
} from '../src/pages/webhookLogic.js'

const known = 'ABCDEF00-0000-0000-0000-000000000001'
const missing = 'abcdef00000000000000000000000002'
const users = new Map([[compactUserId(known), 'Alice']])
const entry = {
  NotifierKey: 'webhooks', FriendlyName: 'Example', Options: { Url: 'https://example.org/hook' },
  UserId: known, UserIds: [known, missing], DeviceIds: ['Client, Office', 'TV'], IsSelfNotification: true,
  GroupItems: true, Enabled: true, LibraryIds: ['1'], EventIds: ['playback.start'],
}

test('unknown users are visible and removable without losing compact or hyphenated UUID matches', () => {
  const form = fromNotificationInfo({ ...entry, IsSelfNotification: false })
  assert.deepEqual(webhookScope(form, users).missingUserIds, [missing])
  form.userIds = toggleWebhookUser(form.userIds, compactUserId(known))
  assert.deepEqual(form.userIds, [missing])
  assert.equal(webhookScope(form, users).userSummary, '限定 1 位用户')
  assert.deepEqual(buildNotificationPayload(form).payload?.UserIds, [missing])
  form.userIds = toggleWebhookUser(form.userIds, missing)
  assert.equal(webhookScope(form, users).userSummary, '全部用户')
  assert.deepEqual(buildNotificationPayload(form).payload?.UserIds, [])
})

test('owner-only mode takes precedence but preserves the user filter and exact device entries', () => {
  const form = fromNotificationInfo(entry)
  const scope = webhookScope(form, users)
  assert.equal(scope.userSummary, '仅通知所有者（Alice）')
  assert.equal(scope.deviceSummary, '限定 2 台设备')
  assert.deepEqual(form.deviceIds, entry.DeviceIds)
  const payload = buildNotificationPayload({ ...form, friendlyName: 'Renamed' }).payload
  assert.equal(payload?.IsSelfNotification, true)
  assert.equal(payload?.UserId, known)
  assert.deepEqual(payload?.UserIds, entry.UserIds)
  assert.deepEqual(payload?.DeviceIds, entry.DeviceIds)
  form.isSelfNotification = false
  form.deviceIds = ['TV']
  assert.equal(webhookScope(form, users).userSummary, '限定 2 位用户')
  assert.equal(buildNotificationPayload(form).payload?.IsSelfNotification, false)
  assert.deepEqual(buildNotificationPayload(form).payload?.DeviceIds, ['TV'])
  form.deviceIds = []
  assert.deepEqual(buildNotificationPayload(form).payload?.DeviceIds, [])
  assert.equal(webhookScope(form, users).deviceSummary, '全部设备')
})

test('blank device entries cannot accidentally widen scope', () => {
  const form = { ...emptyEditor(), url: 'https://example.org', deviceIds: [' '] }
  assert.ok(buildNotificationPayload(form).error?.includes('设备 ID'))
  assert.equal(buildNotificationPayload(form).payload, undefined)
})

const token = '123456789:AAH_example_token_for_tests-123'
const chatId = '-1001234567890123456'
const messageThreadId = '9007199254740995'
const defaultUrl = 'https://api.telegram.org'
const proxyUrl = 'https://proxy.example.org/Telegram'

function telegramForm() {
  return { ...emptyTelegramEditor(), botToken: token, chatId }
}

function savedTelegram(apiBaseUrl = defaultUrl) {
  return fromNotificationInfo({
    ...entry, Id: 'tg-1', NotifierKey: ' Telegram ', HasBotToken: true, BotToken: token,
    Options: { ChatId: chatId, MessageThreadId: messageThreadId, ApiBaseUrl: apiBaseUrl },
  })
}

function validPayload(form: EditorFormState) {
  const { payload, error } = buildNotificationPayload(form)
  assert.equal(error, undefined)
  assert.ok(payload)
  return payload
}

function expectError(form: EditorFormState, field: string) {
  const { payload, error } = buildNotificationPayload(form)
  assert.equal(payload, undefined)
  assert.ok(error?.includes(field), error)
}

test('Webhook payloads retain format and write-only header behavior without Telegram fields', () => {
  const form = fromNotificationInfo({
    ...entry, Id: 'hook-1', CustomHeaderNames: ['X-Test'],
    Options: { ...entry.Options, EnableMultipartFormData: 'false' },
  })
  assert.deepEqual(form.existingHeaderNames, ['X-Test'])
  assert.equal(form.headersText, '')
  const payload = validPayload({ ...form, botToken: token })
  assert.deepEqual(payload, {
    ...entry, Id: 'hook-1', Options: { Url: entry.Options.Url, EnableMultipartFormData: 'false' },
  })
  assert.equal('BotToken' in payload, false)
  expectError({ ...form, url: '' }, '请填写目标 URL')
  expectError({ ...form, url: 'ftp://example.org' }, '目标 URL 必须')
  expectError({ ...form, headersText: 'broken' }, '请求头格式错误')
  const updated = validPayload({ ...form, enableMultipart: true, headersText: 'X-Test: value:123' })
  assert.equal(updated.Options.EnableMultipartFormData, 'true')
  assert.deepEqual(updated.CustomHeaders, { 'X-Test': 'value:123' })
  const cleared = validPayload({ ...form, headersText: 'broken', clearCustomHeaders: true })
  assert.equal(cleared.ClearCustomHeaders, true)
  assert.equal('CustomHeaders' in cleared, false)
})

test('Webhook custom headers reject invalid names, empty values, exact and case-insensitive duplicates', () => {
  const form = { ...emptyEditor(), url: 'https://example.org/hook?token=ok' }
  expectError({ ...form, headersText: 'Invalid Name: secret' }, '第 1 行请求头格式错误')
  expectError({ ...form, headersText: 'X-Empty:   ' }, '第 1 行请求头格式错误')
  expectError({ ...form, headersText: 'X-Token: first\nX-Token: second' }, '第 2 行请求头名称重复')
  expectError({ ...form, headersText: 'Authorization: Bearer a\nx-custom: 1\nauthorization: Bearer b' }, '第 3 行请求头名称重复')
  const { error } = buildNotificationPayload({ ...form, headersText: 'X-Secret: top-secret-val\nx-secret: leak-check' })
  assert.ok(error && !error.includes('top-secret-val') && !error.includes('leak-check'))
  for (const badUrl of [
    'https://user:pass@example.org/hook',
    'https://@example.org/hook',
    'https://example.org/hook#frag',
    'https://example.org/a\\b',
    'https://example.org/a\nb',
  ]) {
    expectError({ ...form, url: badUrl }, '目标 URL 必须')
  }
})

test('Webhook URL changes with existing headers require explicit clear or replacement headers', () => {
  const form = fromNotificationInfo({
    ...entry,
    Id: 'hook-2',
    CustomHeaderNames: ['Authorization', 'X-Webhook-Secret'],
    Options: { Url: 'https://example.org/hook', EnableMultipartFormData: 'true' },
  })
  assert.equal(form.originalUrl, 'https://example.org/hook')
  assert.equal(isWebhookUrlChangedWithHeaders(form), false)
  assert.equal(isWebhookUrlChangedWithHeaders({ ...form, url: '  https://example.org/hook  ' }), false)
  assert.ok(validPayload({ ...form, url: '  https://example.org/hook  ' }))

  const changed = { ...form, url: 'https://other.example.org/hook' }
  assert.equal(isWebhookUrlChangedWithHeaders(changed), true)
  expectError(changed, '修改目标 URL 后不能沿用')
  expectError({ ...changed, headersText: '  \n\t  ' }, '修改目标 URL 后不能沿用')

  const replaced = validPayload({ ...changed, headersText: 'Authorization: Bearer new-token' })
  assert.deepEqual(replaced.CustomHeaders, { Authorization: 'Bearer new-token' })
  assert.equal('ClearCustomHeaders' in replaced, false)

  const cleared = validPayload({ ...changed, clearCustomHeaders: true })
  assert.equal(cleared.ClearCustomHeaders, true)
  assert.equal('CustomHeaders' in cleared, false)

  // Endpoints without existing headers can change URL freely without supplying headers.
  const noHeaders = fromNotificationInfo({ ...entry, Id: 'hook-3', CustomHeaderNames: [] })
  assert.equal(isWebhookUrlChangedWithHeaders({ ...noHeaders, url: 'https://other.example.org/hook' }), false)
  assert.equal(validPayload({ ...noHeaders, url: 'https://other.example.org/hook' }).Options.Url, 'https://other.example.org/hook')
})

test('Telegram defaults match the notification catalog and use fresh event lists', () => {
  const form = emptyTelegramEditor()
  assert.equal(form.notifierKey, 'telegram')
  assert.equal(form.enabled, true)
  assert.equal(form.groupItems, true)
  assert.deepEqual(form.eventIds, [...TELEGRAM_RECOMMENDED_EVENTS])
  assert.deepEqual(form.eventIds, ['library.new', 'scheduledtasks.failed', 'user.authenticationfailed'])
  assert.notEqual(form.eventIds, emptyTelegramEditor().eventIds)
  assert.equal(form.imageMode, 'backdrop_first')
  assert.equal(form.disableNotification, false)
  assert.equal(form.debounceSeconds, '30')
  assert.equal(form.maxBatchSeconds, '180')
  assert.equal(form.editWindowMinutes, '15')
  assert.equal(form.bulkDigestThreshold, '5')
  assert.equal(form.apiBaseUrl, '')
  assert.equal(form.originalApiBaseUrl, '')
  assert.equal(form.botToken, '')
  assert.equal(form.hasBotToken, false)
  assert.equal(form.chatId, '')
  assert.equal(form.messageThreadId, '')
})

test('Telegram detection tolerates casing and whitespace, legacy records remain Webhooks', () => {
  for (const key of ['telegram', 'Telegram', ' TeLeGrAm ']) assert.equal(isTelegramNotifier(key), true)
  for (const key of ['webhooks', undefined, null, '', 'other']) assert.equal(isTelegramNotifier(key), false)
  assert.equal(normalizeTelegramImageMode('poster_first'), 'poster_first')
  assert.equal(normalizeTelegramImageMode('text_only'), 'text_only')
  assert.equal(normalizeTelegramImageMode('unknown'), 'backdrop_first')
  assert.equal(normalizeTelegramImageMode(), 'backdrop_first')
})

test('Telegram requires a well-formed token on create or when no token is stored', () => {
  const form = telegramForm()
  expectError({ ...form, botToken: ' ' }, '请填写 Telegram Bot Token')
  expectError({ ...form, botToken: '', hasBotToken: true }, '请填写 Telegram Bot Token')
  expectError({ ...savedTelegram(), hasBotToken: false }, '请填写 Telegram Bot Token')
  expectError({ ...savedTelegram(), botToken: 'invalid' }, 'Bot Token')
  for (const botToken of [
    '12345:short', '1234:abcdefghijklmnopqrst', '123456789012345678901:abcdefghijklmnopqrst',
    '12345:abc defghijklmnopqrstuv', '12345:abc\0defghijklmnopqrstuv', '12345:abcdefghijklmnopqrst/',
    '12345:' + 'a'.repeat(251),
  ]) {
    expectError({ ...form, botToken }, 'Bot Token')
  }
  const longest = '12345:' + 'a'.repeat(250)
  assert.equal(validPayload({ ...form, botToken: longest }).BotToken, longest)
})

test('Telegram validates chat names, signed 64-bit chats, positive topics and device filters', () => {
  const form = telegramForm()
  expectError({ ...form, deviceIds: ['TV', ' '] }, '设备 ID')
  expectError({ ...form, chatId: ' ' }, '请填写 Chat ID')
  for (const invalid of [
    '0', '-0', '+1', '1.2', '0xff', 'abc', '１２３', '-9223372036854775809', '9223372036854775808',
    '@abc', '@1abc', '@bad-name', '@' + 'a'.repeat(65),
  ]) {
    expectError({ ...form, chatId: invalid }, 'Chat ID')
  }
  for (const invalid of ['0', '-1', '+1', 'abc', '1.0', '0x10', '9223372036854775808']) {
    expectError({ ...form, messageThreadId: invalid }, '话题 ID')
  }
  for (const value of ['-9223372036854775808', '9223372036854775807', '@My_Channel', '@' + 'a'.repeat(64)]) {
    assert.equal(validPayload({ ...form, chatId: value }).Options.ChatId, value)
  }
  const options = validPayload({ ...form, chatId: ' -00042 ', messageThreadId: ' 0001 ' }).Options
  assert.equal(options.ChatId, '-42')
  assert.equal(options.MessageThreadId, '1')
  const maxTopic = '9223372036854775807'
  assert.equal(validPayload({ ...form, messageThreadId: maxTopic }).Options.MessageThreadId, maxTopic)
})

test('Telegram validates raw URLs before parsing can erase userinfo or traversal segments', () => {
  assert.equal(normalizeTelegramApiBaseUrl(null), defaultUrl)
  assert.equal(normalizeTelegramApiBaseUrl('  '), defaultUrl)
  assert.equal(normalizeTelegramApiBaseUrl(' HTTPS://Proxy.Example.Org:443/Telegram/// '), proxyUrl)
  assert.equal(normalizeTelegramApiBaseUrl(' partial input/// '), 'partial input')
  for (const apiBaseUrl of [
    'partial input', 'http://example.org', 'https:///example.org', 'https://', 'https://bad host',
    'https://example.org?x=1', 'https://example.org?', 'https://example.org#x', 'https://example.org#',
    'https://user:pass@example.org', 'https://@example.org', 'https://example.org/a\\b',
    'https://example.org/a\nb', 'https://example.org/a/../b', 'https://example.org/%2e%2E',
    'https://example.org/.%2e/b', 'https://example.org/a/%2E./',
  ]) {
    expectError({ ...telegramForm(), apiBaseUrl }, 'API')
  }
})

test('Telegram rejects invalid or blank timing values and enforces the debounce floor on batches', () => {
  const invalidFields: ReadonlyArray<{
    label: string
    values: readonly string[]
    patch: (value: string) => Partial<EditorFormState>
  }> = [
    { label: '防抖静默', values: ['4', '301'], patch: debounceSeconds => ({ debounceSeconds }) },
    { label: '单批最大等待', values: ['14', '29', '901'], patch: maxBatchSeconds => ({ maxBatchSeconds }) },
    { label: '原地编辑窗口', values: ['61'], patch: editWindowMinutes => ({ editWindowMinutes }) },
    { label: '跨片折叠阈值', values: ['1', '51'], patch: bulkDigestThreshold => ({ bulkDigestThreshold }) },
  ]
  for (const { label, values, patch } of invalidFields) {
    for (const raw of [...values, '', '   ', '-1', '30.0', '3e1', 'abc', '３０']) {
      expectError({ ...telegramForm(), ...patch(raw) }, label)
    }
  }
  const padded = validPayload({ ...telegramForm(), debounceSeconds: ' 30 ' })
  assert.equal(padded.Options.DebounceSeconds, '30')
  validPayload({
    ...telegramForm(), debounceSeconds: '5', maxBatchSeconds: '15', editWindowMinutes: '60', bulkDigestThreshold: '50',
  })
  validPayload({
    ...telegramForm(), debounceSeconds: '300', maxBatchSeconds: '300', editWindowMinutes: '0', bulkDigestThreshold: '2',
  })
  validPayload({ ...telegramForm(), maxBatchSeconds: '900' })
})

test('Telegram creation writes only whitelisted string options and keeps the token at the top level', () => {
  const payload = validPayload({
    ...telegramForm(), botToken: ' ' + token + ' ', messageThreadId, friendlyName: ' ',
    userIds: [known], userId: known, isSelfNotification: true, libraryIds: ['1'], deviceIds: [' TV '],
    url: 'https://example.org', headersText: 'private', clearCustomHeaders: true,
  })
  assert.equal(payload.NotifierKey, 'telegram')
  assert.equal(payload.ServiceName, 'Telegram')
  assert.equal(payload.PluginId, 'f4b9e6a2-7c31-4d8e-9a52-1b6e4c8d3f01')
  assert.equal(payload.SetupModuleUrl, 'web/configurationpage?name=telegrameditorjs')
  assert.equal(payload.FriendlyName, 'Telegram')
  assert.equal(payload.UserId, known)
  assert.equal(payload.IsSelfNotification, true)
  assert.deepEqual(payload.UserIds, [known])
  assert.deepEqual(payload.DeviceIds, ['TV'])
  assert.deepEqual(payload.LibraryIds, ['1'])
  assert.deepEqual(payload.EventIds, [...TELEGRAM_RECOMMENDED_EVENTS])
  assert.deepEqual(payload.CustomHeaders, {})
  assert.equal('ClearCustomHeaders' in payload, false)
  assert.equal(payload.BotToken, token)
  assert.equal('BotToken' in payload.Options, false)
  assert.deepEqual(payload.Options, {
    ChatId: chatId, MessageThreadId: messageThreadId, ApiBaseUrl: defaultUrl,
    ImageMode: 'backdrop_first', DisableNotification: 'false', DebounceSeconds: '30',
    MaxBatchSeconds: '180', EditWindowMinutes: '15', BulkDigestThreshold: '5',
  })
})

test('Telegram supports named channels, a normalized proxy, silent mode and disabled digests', () => {
  const form = { ...telegramForm(), apiBaseUrl: ' HTTPS://Proxy.Example.Org/Telegram/// ' }
  assert.equal(isTelegramApiBaseUrlChanged(form), false)
  const { Options } = validPayload({
    ...form, chatId: ' @my_channel ', messageThreadId: ' ', disableNotification: true,
    imageMode: 'text_only', bulkDigestThreshold: '0',
  })
  assert.equal(Options.ChatId, '@my_channel')
  assert.equal('MessageThreadId' in Options, false)
  assert.equal(Options.ApiBaseUrl, proxyUrl)
  assert.equal(Options.BulkDigestThreshold, '0')
  assert.equal(Options.DisableNotification, 'true')
  assert.equal(Options.ImageMode, 'text_only')
})

test('editing Telegram preserves exact IDs and saved settings without copying a response token', () => {
  const form = savedTelegram('HTTPS://PROXY.EXAMPLE.ORG/Telegram/')
  assert.equal(form.notifierKey, 'telegram')
  assert.equal(form.chatId, chatId)
  assert.equal(form.messageThreadId, messageThreadId)
  assert.equal(form.hasBotToken, true)
  assert.equal(form.botToken, '')
  assert.equal(form.originalApiBaseUrl, proxyUrl)
  assert.equal(form.apiBaseUrl, proxyUrl)
  assert.equal(isTelegramApiBaseUrlChanged(form), false)
  const payload = validPayload(form)
  assert.equal(payload.Id, 'tg-1')
  assert.equal('BotToken' in payload, false)
  assert.equal(payload.Options.ChatId, chatId)
  assert.equal(payload.Options.MessageThreadId, messageThreadId)
  const custom = fromNotificationInfo({
    ...payload, Options: {
      ...payload.Options, ImageMode: 'poster_first', DisableNotification: 'true',
      DebounceSeconds: '45', MaxBatchSeconds: '600', EditWindowMinutes: '0', BulkDigestThreshold: '2',
    },
  })
  assert.equal(custom.imageMode, 'poster_first')
  assert.equal(custom.disableNotification, true)
  assert.equal(custom.debounceSeconds, '45')
  assert.equal(custom.maxBatchSeconds, '600')
  assert.equal(custom.editWindowMinutes, '0')
  assert.equal(custom.bulkDigestThreshold, '2')
})

test('equivalent Telegram API addresses omit the saved token entirely', () => {
  const form = savedTelegram()
  assert.equal(form.originalApiBaseUrl, defaultUrl)
  assert.equal(form.apiBaseUrl, '')
  for (const apiBaseUrl of ['', defaultUrl, 'https://API.TELEGRAM.ORG/', 'https://api.telegram.org:443///']) {
    const edit = { ...form, apiBaseUrl, botToken: ' ' }
    assert.equal(isTelegramApiBaseUrlChanged(edit), false)
    assert.equal('BotToken' in validPayload(edit), false)
  }
  const proxyEdit = { ...savedTelegram(proxyUrl), apiBaseUrl: 'HTTPS://PROXY.EXAMPLE.ORG:443/Telegram/' }
  assert.equal(isTelegramApiBaseUrlChanged(proxyEdit), false)
  assert.equal('BotToken' in validPayload(proxyEdit), false)
})

test('changing, clearing or repointing a Telegram proxy requires a new explicit token', () => {
  for (const [previous, apiBaseUrl] of [
    [defaultUrl, proxyUrl], [proxyUrl, ''], [proxyUrl, defaultUrl],
    [proxyUrl, 'https://other.example.org/Telegram'], [proxyUrl, 'https://proxy.example.org/telegram'],
  ]) {
    const edit = { ...savedTelegram(previous), apiBaseUrl }
    assert.equal(isTelegramApiBaseUrlChanged(edit), true)
    expectError(edit, '修改 API 地址后必须重新填写 Bot Token')
    const replacement = token + '_new'
    const payload = validPayload({ ...edit, botToken: replacement })
    assert.equal(payload.BotToken, replacement)
    assert.equal('BotToken' in payload.Options, false)
    assert.equal(payload.Options.ApiBaseUrl, apiBaseUrl || defaultUrl)
  }
})

test('channel changes replace defaults, retain custom scopes and events, and discard channel secrets', () => {
  const webhook = { ...emptyEditor(), url: 'https://example.org', headersText: 'X-Test: example' }
  assert.equal(webhook.notifierKey, 'webhooks')
  assert.deepEqual(webhook.eventIds, [...WEBHOOK_DEFAULT_EVENTS])
  assert.equal(switchEditorChannel(webhook, 'webhooks'), webhook)
  const telegram = switchEditorChannel(webhook, 'telegram')
  assert.deepEqual(telegram, emptyTelegramEditor())
  assert.deepEqual(switchEditorChannel({ ...telegram, botToken: token }, 'webhooks'), emptyEditor())
  const shared = {
    friendlyName: 'Family', enabled: false, userIds: [known], userId: known, deviceIds: ['TV'],
    libraryIds: ['1'], isSelfNotification: true, groupItems: false, eventIds: ['playback.pause'],
  }
  const custom = switchEditorChannel({ ...webhook, ...shared }, 'telegram')
  assert.deepEqual(custom, { ...emptyTelegramEditor(), ...shared })
  assert.deepEqual(switchEditorChannel({ ...custom, eventIds: [] }, 'webhooks').eventIds, [])
  const saved = savedTelegram()
  assert.equal(switchEditorChannel(saved, 'webhooks'), saved)
  const savedWebhook = { ...webhook, id: 'web-1' }
  assert.equal(switchEditorChannel(savedWebhook, 'telegram'), savedWebhook)
})
