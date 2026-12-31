import test from 'node:test'
import assert from 'node:assert/strict'
import { api } from '../src/api.js'
import { authGeneration, changeIdentity } from '../src/api/session.js'
import { clearViewCache, getCachedView, setCachedView } from '../src/lib/viewCache.js'
import { readParentPreview, rememberParentPreview } from '../src/lib/mediaPreview.js'

const item = { Id: '42', Name: 'private', Type: 'Series' }
const login = { token: 'token', userId: 'alice', serverId: 'server', epoch: 'first' }
const key = 'page:media:parentPreviews'

test('logout, fresh login, forbidden responses and view cache clearing discard all parent previews', async () => {
  const original = globalThis.fetch
  try {
    changeIdentity(login)
    rememberParentPreview(item)
    assert.equal(readParentPreview(item.Id), item)
    assert.equal(readParentPreview('99'), null)
    const old = getCachedView(key)
    globalThis.fetch = async () => new Response(null, { status: 204 })
    await api.logout()
    assert.equal(getCachedView(key), undefined)
    changeIdentity({ ...login, userId: 'bob' })
    assert.equal(readParentPreview(item.Id), null)
    rememberParentPreview(item)
    changeIdentity({ ...login, epoch: 'second' })
    assert.equal(getCachedView(key), undefined)
    // Even if an old snapshot is restored, a new login for the same account must reject it.
    setCachedView(key, old)
    assert.equal(readParentPreview(item.Id), null)
    setCachedView(key, new Map([[item.Id, { item, authGeneration, userId: 'bob' }]]))
    assert.equal(readParentPreview(item.Id), null)
    rememberParentPreview(item)
    globalThis.fetch = async () => new Response('denied', { status: 403 })
    await assert.rejects(api.getItem(item.Id), /denied/)
    assert.equal(readParentPreview(item.Id), null)
    rememberParentPreview(item)
    clearViewCache()
    assert.equal(readParentPreview(item.Id), null)
  } finally {
    changeIdentity(null)
    globalThis.fetch = original
  }
})

test('a storage identity change detaches the tab before reading a preview', () => {
  const previous = Object.getOwnPropertyDescriptor(globalThis, 'localStorage')
  try {
    const values = new Map<string, string>()
    Object.defineProperty(globalThis, 'localStorage', { configurable: true, value: {
      getItem: (key: string) => values.get(key) ?? null,
      setItem: (key: string, value: string) => values.set(key, value),
      removeItem: (key: string) => values.delete(key),
    } })
    changeIdentity(login)
    rememberParentPreview(item)
    values.set('linlang-auth', JSON.stringify({ ...login, userId: 'bob' }))
    assert.equal(readParentPreview(item.Id), null)
    assert.equal(getCachedView(key), undefined)
  } finally {
    if (previous) Object.defineProperty(globalThis, 'localStorage', previous)
    else Reflect.deleteProperty(globalThis, 'localStorage')
  }
})
