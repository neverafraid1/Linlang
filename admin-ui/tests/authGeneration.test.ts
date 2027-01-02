import test from 'node:test'
import assert from 'node:assert/strict'
import { readIdentity } from '../src/lib/storage.js'
import { mapSettledWithConcurrency } from '../src/concurrency.js'
import { api, captureSession, onSessionReset } from '../src/api.js'

test('delayed 401s, profile reads and logout completion cannot overwrite a new login', async () => {
  const originalFetch = globalThis.fetch
  const storage = Object.getOwnPropertyDescriptor(globalThis, 'localStorage')
  const browser = Object.getOwnPropertyDescriptor(globalThis, 'window')
  const values = new Map<string, string>([
    ['linlang-auth', JSON.stringify({ token: 'same-token', userId: 'old', serverId: 'server', epoch: 'old' })],
  ])
  const redirects: string[] = []
  const pending: Array<(response: Response) => void> = []
  try {
    Object.defineProperty(globalThis, 'localStorage', {
      configurable: true,
      value: {
        getItem: (key: string) => values.get(key) ?? null,
        setItem: (key: string, value: string) => values.set(key, value),
        removeItem: (key: string) => values.delete(key),
      },
    })
    Object.defineProperty(globalThis, 'window', {
      configurable: true,
      value: Object.assign(new EventTarget(), {
        location: {
          pathname: '/web/',
          assign: (url: string) => redirects.push(url),
          replace: (url: string) => redirects.push(url),
        },
      }),
    })
    globalThis.fetch = async path => {
      if (path === '/Users/AuthenticateByName') {
        return new Response(JSON.stringify({
          AccessToken: 'same-token', User: { Id: 'new', Name: 'Alice' }, ServerId: 'server',
        }))
      }
      return new Promise<Response>(resolve => pending.push(resolve))
    }
    const unauthorized = () => new Response('expired', { status: 401 })
    const file = new Blob() as File
    const stale = [
      api.getLibraries(),
      api.uploadItemImage('1', 'Primary', file),
      api.uploadBackup(file),
      api.downloadBackup('backup.gz'),
    ].map(request => assert.rejects(request, /登录身份已变更/))
    const session = captureSession()
    const writes: string[] = []
    const batch = mapSettledWithConcurrency(['1', '2', '3', '4'], 2, id => {
      writes.push(id)
      return api.updateItemMetadata(id, { LockData: true })
    }, session)
    assert.deepEqual(writes, ['1', '2'])
    const logout = api.logout()
    await api.login('Alice', '')
    let bodyReads = 0
    for (const respond of pending.splice(0, 6)) {
      const response = unauthorized()
      response.text = async () => { bodyReads++; return 'stale error' }
      respond(response)
    }
    const results = await batch
    assert.deepEqual(writes, ['1', '2'])
    assert.deepEqual(results.map(result => result.status), ['rejected', 'rejected'])
    assert.equal(bodyReads, 0)
    assert.equal(session(), false)
    pending.shift()!(new Response(null, { status: 204 }))
    await Promise.all([...stale, logout])
    assert.equal(readIdentity()?.userId, 'new')
    assert.equal(readIdentity()?.token, 'same-token')
    assert.deepEqual(redirects, [])

    const oldProfile = api.getUser('new')
    await api.login('Alice', '')
    pending.shift()!(new Response(JSON.stringify({
      Id: 'new', Name: 'Old name', Policy: { IsAdministrator: true },
    })))
    await assert.rejects(oldProfile, /登录身份已变更/)
    assert.deepEqual(api.getCachedUserSummary(), { id: 'new', name: 'Alice', isAdmin: false })

    const current = assert.rejects(api.getLibraries(), /expired/)
    pending.shift()!(unauthorized())
    await current
    assert.equal(readIdentity(), null)
    assert.deepEqual(redirects, ['/web/login'])

    let activeResetCalls = 0
    let unsubscribedResetCalls = 0
    const unsubscribeActive = onSessionReset(() => { activeResetCalls += 1 })
    const unsubscribeRemoved = onSessionReset(() => { unsubscribedResetCalls += 1 })
    unsubscribeRemoved()

    await api.login('Alice', '')
    assert.equal(activeResetCalls, 1)
    assert.equal(unsubscribedResetCalls, 0)

    unsubscribeActive()
    await api.login('Alice', '')
    assert.equal(activeResetCalls, 1)

    const unsubscribeCrossTab = onSessionReset(() => { activeResetCalls += 1 })

    let finish!: (text: string) => void
    let entered!: () => void
    const parsing = new Promise<void>(resolve => { entered = resolve })
    const delayed = new Response(null, { status: 403 })
    delayed.text = () => new Promise<string>(resolve => { finish = resolve; entered() })
    const replaced = assert.rejects(api.getLibraries(), /登录身份已变更/)
    pending.shift()!(delayed)
    await parsing
    const currentIdentity = readIdentity()
    assert.ok(currentIdentity)
    const next = { ...currentIdentity, userId: 'bob', token: 'new-token' }
    values.set('linlang-auth', JSON.stringify(next))
    finish(JSON.stringify({ message: 'User account is disabled.' }))
    await replaced
    assert.equal(activeResetCalls, 2)
    unsubscribeCrossTab()
    assert.equal(readIdentity()?.userId, 'bob')
    assert.deepEqual(redirects, ['/web/login', '/web/'])
    await assert.rejects(api.deleteCollection('9'), /登录身份已变更/)
    assert.equal(pending.length, 0)
  } finally {
    globalThis.fetch = originalFetch
    if (storage) Object.defineProperty(globalThis, 'localStorage', storage)
    else Reflect.deleteProperty(globalThis, 'localStorage')
    if (browser) Object.defineProperty(globalThis, 'window', browser)
    else Reflect.deleteProperty(globalThis, 'window')
  }
})
