import test from 'node:test'
import assert from 'node:assert/strict'
import {
  buildNotificationPayload, compactUserId, emptyEditor, fromNotificationInfo, toggleWebhookUser, webhookScope,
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
