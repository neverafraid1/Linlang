import assert from 'node:assert/strict'
import test from 'node:test'
import { api, type UserPolicy } from '../src/api.js'
import {
  enabledLibraryIds, policyChanges, RESUME_REWIND_MAX_SECONDS, RESUME_REWIND_MIN_SECONDS,
  userPermissionPreview, validateResumeRewindDraft, validStreamLimit,
} from '../src/pages/usersLogic.js'

test('ordinary user grants are previewed by group without including account or device data', () => {
  const policy = {
    IsDisabled: true, EnabledDevices: ['private-device'],
    EnableAllFolders: false, EnabledFolders: [10, ' 10 ', '20'],
    MaxParentalRating: 7, BlockedTags: ['动画'], IsTagBlockingModeInclusive: true, BlockUnratedItems: ['Movie'],
    EnableMediaPlayback: true, EnableAudioPlaybackTranscoding: true, EnableVideoPlaybackTranscoding: false,
    EnablePlaybackRemuxing: false, RemoteClientBitrateLimit: 1_000_000, SimultaneousStreamLimit: 2,
  } as UserPolicy
  assert.deepEqual(enabledLibraryIds(policy.EnabledFolders), new Set(['10', '20']))
  assert.equal(enabledLibraryIds([Number.MAX_SAFE_INTEGER + 1]), null)
  assert.deepEqual(userPermissionPreview(policy, [{ Id: '10', Name: '电影' }], [{ Value: 7, Name: 'PG-13' }]), {
    Libraries: '电影、ID 20',
    ParentalControl: '最高分级 PG-13 · 只允许标签 动画 · 屏蔽未分级 Movie',
    Playback: '允许播放 · 音频转码开 · 视频转码关 · 转封装关 · 远程码率 1000000 bps · 最多同时播放 2 路',
  })
  const restricted = userPermissionPreview({
    ...policy, EnabledFolders: [], IsTagBlockingModeInclusive: false, BlockUnratedItems: true, MaxParentalRating: 0,
  }, [], [])
  assert.equal(restricted.Libraries, '未授权任何媒体库')
  assert.equal(restricted.ParentalControl, '仅未分级 · 屏蔽标签 动画 · 屏蔽未分级内容')
  const unlimited = userPermissionPreview({
    ...policy, EnableAllFolders: true, MaxParentalRating: null, BlockedTags: [], BlockUnratedItems: false,
    SimultaneousStreamLimit: 0, RemoteClientBitrateLimit: 0,
  }, [], [])
  assert.equal(unlimited.Libraries, '全部媒体库')
  assert.equal(unlimited.ParentalControl, '不限分级')
  assert.ok(unlimited.Playback.endsWith('远程码率不限 · 并发不限'))
})

test('creating a user submits password and selected groups once, without forwarding source permissions', async () => {
  const fetch = globalThis.fetch
  const storage = Object.getOwnPropertyDescriptor(globalThis, 'localStorage')
  const requests: unknown[] = []
  try {
    const auth = JSON.stringify({ token: 'mock', userId: 'admin', serverId: 'server', epoch: '1' })
    Object.defineProperty(globalThis, 'localStorage', {
      configurable: true,
      value: { getItem: (key: string) => (key === 'linlang-auth' ? auth : null) },
    })
    globalThis.fetch = async (path, init) => {
      assert.equal(path, '/Linlang/Users')
      assert.equal(init?.method, 'POST')
      const body = JSON.parse(String(init?.body))
      requests.push(body)
      if (body.CopyFromUserId === 'gone') return new Response('来源用户不存在', { status: 404 })
      return Response.json({ Id: 'new-user', Name: body.Name })
    }
    await api.createUser('default', '')
    await api.createUser('copy', 'new password', { userId: 'ordinary', options: ['Libraries', 'Playback'] })
    await assert.rejects(api.createUser('invalid', '', { userId: 'source', options: [] }), /至少一组/)
    await assert.rejects(api.createUser('invalid', '', { userId: '', options: ['Libraries'] }), /来源用户/)
    await assert.rejects(api.createUser('other', '', { userId: 'gone', options: ['ParentalControl'] }), /来源用户不存在/)
    assert.deepEqual(requests, [
      { Name: 'default', Password: '' },
      { Name: 'copy', Password: 'new password', CopyFromUserId: 'ordinary', UserCopyOptions: ['Libraries', 'Playback'] },
      { Name: 'other', Password: '', CopyFromUserId: 'gone', UserCopyOptions: ['ParentalControl'] },
    ])
  } finally {
    globalThis.fetch = fetch
    if (storage) Object.defineProperty(globalThis, 'localStorage', storage)
    else Reflect.deleteProperty(globalThis, 'localStorage')
  }
})

test('stream limits accept only nonnegative signed 32-bit integers and save through the playback tab', () => {
  for (const value of [0, 1, 2_147_483_647]) assert.equal(validStreamLimit(value), true)
  for (const value of [undefined, NaN, -1, 0.5, Infinity, 2_147_483_648]) assert.equal(validStreamLimit(value), false)
  const old = { SimultaneousStreamLimit: 1, IsDisabled: false }
  const draft = { SimultaneousStreamLimit: 0, IsDisabled: true }
  assert.deepEqual(policyChanges('access', old, draft), { IsDisabled: true })
  assert.deepEqual(policyChanges('playback', old, draft), { SimultaneousStreamLimit: 0 })
  assert.deepEqual(policyChanges('playback', old, old), {})
})

test('resume rewind string draft accepts 0 to 300 seconds and fails closed on invalid input', () => {
  for (const raw of [String(RESUME_REWIND_MIN_SECONDS), '15', String(RESUME_REWIND_MAX_SECONDS)]) {
    assert.deepEqual(validateResumeRewindDraft(raw), { value: Number(raw), error: null })
  }
  for (const raw of ['', ' ', '-1', '301', '1.5', 'abc', '1e2']) {
    const result = validateResumeRewindDraft(raw)
    assert.equal(result.value, null)
    assert.ok(result.error?.includes('恢复播放回退'))
  }
})
