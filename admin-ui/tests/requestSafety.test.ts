import test from 'node:test'
import assert from 'node:assert/strict'
import { api, imageUrl, remoteImageUrl } from '../src/api.js'
import { activationUrl, encodePathSegment, mediaId, mediaParents } from '../src/lib/urls.js'
import { ApiError, invalidSession, responseError, transient } from '../src/lib/httpError.js'
import { libraryOptionsUpdate } from '../src/lib/libraryOptions.js'
import { DEFAULT_LIBRARY_OPTIONS } from '../src/types/library.js'
import { createSingleFlightPoller } from '../src/lib/singleFlightPoller.js'

test('path segments reject navigation, including encoded delimiters, and preserve opaque IDs', () => {
  for (const value of ['', ' ', '.', '..', ' .. ', '..\\x', 'a/../b', 'scan/1', 'scan%2F1', '%25%32%46', '%20', '%C2%85', '%2e%2e', '%252F', 'a%5Cb', 'x\ny']) {
    assert.throws(() => encodePathSegment(value), /路径段/)
  }
  assert.equal(encodePathSegment('a?#%'), 'a%3F%23%25')
  assert.equal(encodePathSegment(0), '0')
  assert.equal(mediaId('9223372036854775807'), '9223372036854775807')
  assert.equal(mediaId('9223372036854775808'), null)
  assert.deepEqual(mediaParents(['1', '2', '3']), ['1', '2', '3'])
  assert.equal(mediaParents(['42\u001f43']), null)
  assert.equal(mediaParents(Array(17).fill('1')), null)
})

test('activation links require the provider HTTPS origin and expected path', () => {
  for (const url of ['http://trakt.tv/activate', 'https://evil.test/activate', 'https://trakt.tv:88/activate',
    'https://user:pw@trakt.tv/activate', 'https://trakt.tv/redirect', 'javascript:alert(1)']) {
    assert.equal(activationUrl('trakt', url, 'X'), null)
  }
  const link = activationUrl('ducklog', 'https://ducklog.feifeiduck.cn/activate?lang=zh#form', 'a+b')
  assert.equal(link, 'https://ducklog.feifeiduck.cn/activate?lang=zh&code=a%2Bb#form')
})

test('login, permission, disabled device and application failures have distinct dispositions', async () => {
  for (const message of ['User account is disabled.', 'This device has been disabled.']) {
    const error = await responseError(Response.json({ code: 'Forbidden', message }, { status: 403 }))
    assert.equal(error.code, 'Forbidden')
    assert.ok(invalidSession('/Users/123', error))
    assert.equal(invalidSession('/Users/AuthenticateByName', error), false)
  }
  for (const message of ['Remote access is disabled.', 'Admin access required', 'This device has been disabled']) {
    assert.equal(invalidSession('/Users/123', new ApiError(403, message)), false)
  }
  assert.equal(invalidSession('/Users/123/Password', new ApiError(401, 'Current password is incorrect')), false)
  assert.ok(invalidSession('/Library', new ApiError(401, 'expired')))
  const limited = await responseError(new Response('busy', { status: 429, headers: { 'Retry-After': '5' } }))
  assert.equal(limited.retryAfterMs, 5000)
  assert.ok(transient(limited))
  assert.equal(transient(new ApiError(503, 'missing credentials')), false)
  assert.equal(transient(new ApiError(502, 'upstream rejected')), false)
  const aborted = new Response(null, { status: 403 })
  aborted.text = async () => { throw new DOMException('cancelled', 'AbortError') }
  await assert.rejects(responseError(aborted), /cancelled/)
})

test('a permanent poll failure blocks automatic refresh until an explicit retry', async () => {
  let attempts = 0
  const poller = createSingleFlightPoller(async () => {
    if (++attempts === 1) throw new ApiError(403, 'denied')
  })
  poller.start()
  await Promise.resolve()
  poller.refresh(false)
  assert.equal(attempts, 1)
  poller.refresh(true)
  assert.equal(attempts, 2)
  poller.stop()
})

test('a replacement update preserves inheritance, explicit providers and deletion guards', () => {
  const original = { ...DEFAULT_LIBRARY_OPTIONS, LinlangMountSentinelFile: 'exists', LinlangAllowMassDelete: false }
  assert.equal(libraryOptionsUpdate(original, original, original), null)
  const draft = { ...original, EnableRealtimeMonitor: !original.EnableRealtimeMonitor }
  const update = libraryOptionsUpdate(original, original, draft)
  assert.ok(update)
  assert.equal('TypeOptions' in update, false)
  assert.equal(update.LinlangAllowMassDelete, false)
  assert.equal(update.LinlangMountSentinelFile, 'exists')
  const explicit = [{ Type: 'Movie', MetadataFetchers: [], MetadataFetcherOrder: [], ImageFetchers: [], ImageFetcherOrder: [], ImageOptions: [] }]
  assert.deepEqual(libraryOptionsUpdate(original, original, { ...draft, TypeOptions: explicit })?.TypeOptions, explicit)
  assert.throws(() => libraryOptionsUpdate(original, { ...original, LinlangAllowMassDelete: true }, draft), /已更新/)
  assert.throws(() => libraryOptionsUpdate(original, original, { ...draft, LinlangMountSentinelFile: '../oops' }), /保护/)
  assert.equal(libraryOptionsUpdate(original, original, { ...draft, LinlangMountSentinelFile: null })?.LinlangMountSentinelFile, null)
})

test('requests encode paths and queries once, forward cancellation and attach image tokens only locally', async () => {
  const previous = Object.getOwnPropertyDescriptor(globalThis, 'localStorage')
  const originalFetch = globalThis.fetch
  const calls: URL[] = []
  const controller = new AbortController()
  try {
    const values = new Map([
      ['linlang-auth', JSON.stringify({ token: 'a&b', userId: 'abc', serverId: 'server', epoch: '1' })],
    ])
    Object.defineProperty(globalThis, 'localStorage', { configurable: true, value: {
      getItem: (key: string) => values.get(key) ?? null,
      setItem: (key: string, value: string) => values.set(key, value),
    } })
    globalThis.fetch = async (path, init) => {
      calls.push(new URL(String(path), 'https://example.test'))
      if (calls.length === 2) assert.equal(init?.signal, controller.signal)
      return Response.json({})
    }
    await assert.rejects(api.getItem('..'), /路径段/)
    await assert.rejects(api.getScheduledTask('task/../admin'), /路径段/)
    for (const id of ['scan/1', 'scan%2F1', 'scan%252F1']) {
      await assert.rejects(api.getScheduledTask(id), /路径段/)
      await assert.rejects(api.runTask(id), /路径段/)
      await assert.rejects(api.stopTask(id), /路径段/)
      await assert.rejects(api.updateTaskTriggers(id, []), /路径段/)
    }
    assert.equal(calls.length, 0)
    await api.deleteLibrary('x&#')
    await api.getRemoteImages('a#b', 'Primary&Type=Logo', controller.signal)
    await api.deleteItemImage('2', 'Primary', 0)
    assert.equal(calls.length, 3)
    assert.equal(calls[0].searchParams.get('Id'), 'x&#')
    assert.equal(calls[1].pathname, '/Items/a%23b/RemoteImages')
    assert.deepEqual(calls[1].searchParams.getAll('Type'), ['Primary&Type=Logo'])
    assert.equal(calls[2].pathname, '/Items/2/Images/Primary/0')
    const remote = 'https://images.example/test?a=1&b=%2F#id'
    const proxy = new URL(remoteImageUrl(remote)!, 'https://example.test')
    assert.equal(proxy.pathname, '/Images/Remote')
    assert.equal(proxy.searchParams.get('ImageUrl'), remote)
    assert.equal(proxy.searchParams.get('api_key'), 'a&b')
    assert.equal(remoteImageUrl(' '), null)
    assert.throws(() => imageUrl(remote), /站内/)
  } finally {
    globalThis.fetch = originalFetch
    if (previous) Object.defineProperty(globalThis, 'localStorage', previous)
    else Reflect.deleteProperty(globalThis, 'localStorage')
  }
})

test('short websocket upgrades consume the retry budget even when probes work', async () => {
  const { watchSocket } = await import('../src/lib/socket.js')
  const originals = new Map(['window', 'document', 'WebSocket'].map(name =>
    [name, Object.getOwnPropertyDescriptor(globalThis, name)]))
  const now = Date.now
  let time = 0
  let tick: (() => void) | undefined
  let probes = 0
  const sockets: MockSocket[] = []
  class MockSocket {
    onopen!: () => void
    onclose!: (event: { code: number }) => Promise<void>
    constructor() { sockets.push(this) }
    close() {}
  }
  const states: string[] = []
  const opened: boolean[] = []
  const document = Object.assign(new EventTarget(), { hidden: false })
  try {
    Date.now = () => time
    Object.defineProperty(globalThis, 'document', { configurable: true, value: document })
    Object.defineProperty(globalThis, 'WebSocket', { configurable: true, value: MockSocket })
    Object.defineProperty(globalThis, 'window', { configurable: true, value: {
      setTimeout: (callback: () => void, delay: number) => {
        tick = () => { time += delay; tick = undefined; callback() }
        return 1
      },
      clearTimeout: () => { tick = undefined },
    } })
    const monitor = watchSocket({
      url: () => 'wss://example.test/socket',
      probe: async () => { probes++ },
      state: status => states.push(status),
      opened: reconnect => opened.push(reconnect),
      message: () => {},
    })
    for (let attempt = 0; attempt < 6; attempt++) {
      const socket = sockets[attempt]
      socket.onopen()
      await socket.onclose({ code: 1006 })
      tick?.()
    }
    assert.equal(probes, 6)
    assert.equal(sockets.length, 6)
    assert.deepEqual(opened, [false, true, true, true, true, true])
    assert.equal(states.at(-1), 'paused')
    document.hidden = true
    monitor.retry()
    assert.equal(sockets.length, 6)
    document.hidden = false
    document.dispatchEvent(new Event('visibilitychange'))
    assert.equal(sockets.length, 7)
    monitor.stop()
    sockets[6].onopen()
    assert.equal(opened.length, 6)
  } finally {
    Date.now = now
    for (const [name, descriptor] of originals) {
      if (descriptor) Object.defineProperty(globalThis, name, descriptor)
      else Reflect.deleteProperty(globalThis, name)
    }
  }
})

test('persisted policy corruption cannot be normalized away by a draft edit', () => {
  const original = { ...DEFAULT_LIBRARY_OPTIONS, LinlangAllowMassDelete: true }
  assert.equal('TypeOptions' in original, false)
  const draft = { ...original, EnableRealtimeMonitor: true }
  for (const key of ['LinlangAllowMassDelete', 'AllowMassDeletionOnScan', 'MassDeletionMinItems',
    'MassDeletionThresholdPercent', 'MountSentinelFile', 'LinlangMountSentinelFile']) {
    const bad = { ...original, [key]: null }
    assert.throws(() => libraryOptionsUpdate(bad, bad, draft), /保护/)
    assert.throws(() => libraryOptionsUpdate(original, bad, draft), /保护/)
  }
  for (const key of ['MountSentinelFile', 'LinlangMountSentinelFile']) {
    for (const value of ['', ' ', ' .ready', '../file']) {
      const bad = { ...original, [key]: value }
      assert.throws(() => libraryOptionsUpdate(bad, bad, draft), /保护/)
    }
    const saved = { ...original, [key]: '.ready' }
    assert.equal(libraryOptionsUpdate(saved, saved, { ...draft, [key]: '' })?.[key], '')
  }
})

test('responseError recognizes the Rust error_code field', async () => {
  const error = await responseError(Response.json({ message: 'stale', error_code: 'Conflict' }, { status: 409 }))
  assert.equal(error.status, 409)
  assert.equal(error.message, 'stale')
  assert.equal(error.code, 'Conflict')
})
