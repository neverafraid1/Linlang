import test from 'node:test'
import assert from 'node:assert/strict'
import {
  captureViewCacheToken,
  clearViewCache,
  LIBRARIES_CACHE_KEY,
  isViewCacheTokenCurrent,
  readView,
  deleteCachedView,
  getCachedView,
  invalidateAllCurationCaches,
  invalidateCoverTargetCaches,
  invalidateDashboardCache,
  invalidateLibraryRelatedCaches,
  invalidateMigrationCaches,
  invalidateUserMediaStateCaches,
  invalidateViewCache,
  setCachedView,
  setCachedViewIfCurrent,
} from '../src/lib/viewCache.js'
import { applyAdminEventCacheInvalidation } from '../src/api/adminEvents.js'

test('viewCache stores, invalidates by prefix, deletes, and clears entries', () => {
  clearViewCache()
  setCachedView('page:collections', { total: 3 })
  setCachedView('page:media:lib-1', { items: ['a'] })
  setCachedView('page:media:lib-2', { items: ['b'] })
  setCachedView('page:tasks', ['t1'])

  assert.deepEqual(getCachedView('page:collections'), { total: 3 })
  invalidateViewCache(['page:media:'])
  assert.equal(getCachedView('page:media:lib-1'), undefined)
  assert.equal(getCachedView('page:media:lib-2'), undefined)
  assert.deepEqual(getCachedView('page:collections'), { total: 3 })
  assert.deepEqual(getCachedView('page:tasks'), ['t1'])

  deleteCachedView('page:tasks')
  assert.equal(getCachedView('page:tasks'), undefined)

  clearViewCache()
  assert.equal(getCachedView('page:collections'), undefined)
})

test('domain invalidation helpers evict all cross-page dependent caches', () => {
  clearViewCache()
  setCachedView('page:dashboard', { name: 'Old' })
  setCachedView('page:settings', { name: 'Old' })
  invalidateDashboardCache()
  assert.equal(getCachedView('page:dashboard'), undefined)
  assert.deepEqual(getCachedView('page:settings'), { name: 'Old' })

  setCachedView('page:home', { resume: [] })
  setCachedView('page:media:root', { libraries: [] })
  setCachedView('page:media:snapshots', new Map())
  setCachedView('page:collections', { total: 1 })
  invalidateUserMediaStateCaches()
  assert.equal(getCachedView('page:home'), undefined)
  assert.equal(getCachedView('page:media:root'), undefined)
  assert.equal(getCachedView('page:media:snapshots'), undefined)
  assert.deepEqual(getCachedView('page:collections'), { total: 1 })

  setCachedView('page:libraries', ['lib1'])
  setCachedView('page:home', { resume: [] })
  setCachedView('page:media:root', { libraries: [] })
  invalidateCoverTargetCaches()
  assert.equal(getCachedView('page:collections'), undefined)
  assert.equal(getCachedView('page:libraries'), undefined)
  assert.equal(getCachedView('page:home'), undefined)
  assert.equal(getCachedView('page:media:root'), undefined)

  setCachedView('page:collections', { total: 2 })
  setCachedView('page:enhancements', {})
  setCachedView('page:metadata:default', {})
  setCachedView('page:dashboard', {})
  invalidateLibraryRelatedCaches()
  assert.equal(getCachedView('page:collections'), undefined)
  assert.equal(getCachedView('page:enhancements'), undefined)
  assert.equal(getCachedView('page:metadata:default'), undefined)
  assert.equal(getCachedView('page:dashboard'), undefined)

  for (const key of [
    'page:libraries',
    'page:external-lists',
    'page:collections',
    'page:playlists',
    'page:users',
    'page:home',
    'page:media:root',
    'page:dashboard',
    'page:metadata:default',
    'page:enhancements',
    'page:tasks',
  ]) {
    setCachedView(key, true)
  }
  invalidateMigrationCaches()
  assert.equal(getCachedView('page:libraries'), undefined)
  assert.equal(getCachedView('page:collections'), undefined)
  assert.equal(getCachedView('page:playlists'), undefined)
  assert.equal(getCachedView('page:users'), undefined)
  assert.equal(getCachedView('page:home'), undefined)
  assert.equal(getCachedView('page:media:root'), undefined)
  assert.equal(getCachedView('page:dashboard'), undefined)
  assert.equal(getCachedView('page:tasks'), true)
})

test('curation evicts both tabs and library jobs while retaining unrelated lists', () => {
  clearViewCache()
  const keys = [
    'page:collections:split', 'page:smart-curation:rules', 'page:libraries:jobs',
    'page:external-lists', 'page:enhancements', 'page:media:root', 'page:metadata:default',
    'page:home', 'page:dashboard',
  ]
  for (const key of [...keys, 'page:playlists', 'page:users']) setCachedView(key, true)
  invalidateAllCurationCaches()
  for (const key of keys) assert.equal(getCachedView(key), undefined)
  assert.equal(getCachedView('page:playlists'), true)
  assert.equal(getCachedView('page:users'), true)
  clearViewCache()
})

test('library subscribers share one read and a mutation supersedes the previous result', async () => {
  clearViewCache()
  const key = LIBRARIES_CACHE_KEY
  let resolve!: (value: string[]) => void
  let calls = 0
  const fetchList = () => {
    calls++
    return new Promise<string[]>(done => { resolve = done })
  }
  const pending = readView(key, fetchList)
  assert.equal(readView(key, fetchList), pending)
  assert.equal(calls, 1)
  invalidateLibraryRelatedCaches()
  const fresh = await readView(key, async () => ['new'])
  resolve(['old'])
  assert.equal((await pending).current(), false)
  assert.equal(fresh.current(), true)
  assert.deepEqual(getCachedView(key), ['new'])
  invalidateLibraryRelatedCaches()
  assert.equal(getCachedView(key), undefined)
})

test('a refresh replaces an in-flight read and logout discards its eventual result', async () => {
  const key = 'page:home'
  const first = readView(key, async () => 'old')
  const fresh = readView(key, async () => 'new', true)
  assert.equal((await first).current(), false)
  assert.equal((await fresh).current(), true)
  const afterLogout = readView(key, async () => 'private')
  clearViewCache()
  const loggedOutSnap = await afterLogout
  assert.equal(loggedOutSnap.current(), false)
  assert.equal(loggedOutSnap.sameSession(), false)
  assert.equal(getCachedView(key), undefined)
})

test('in-session invalidation marks snapshot stale while preserving sameSession for seamless re-read', async () => {
  clearViewCache()
  const key = LIBRARIES_CACHE_KEY
  let resolveFirst!: (value: string[]) => void
  const firstPromise = readView(key, () => new Promise<string[]>(done => { resolveFirst = done }))

  // Invalidate mid-flight within the same user session (e.g. library rename while WebhooksPage mounts).
  invalidateLibraryRelatedCaches()
  resolveFirst(['stale-libs'])

  const firstSnap = await firstPromise
  assert.equal(firstSnap.current(), false)
  assert.equal(firstSnap.sameSession(), true)
  assert.equal(getCachedView(key), undefined)

  // Re-attaching immediately fetches and caches the fresh snapshot in the same session.
  const secondSnap = await readView(key, async () => ['fresh-libs'])
  assert.equal(secondSnap.current(), true)
  assert.equal(secondSnap.sameSession(), true)
  assert.deepEqual(getCachedView(key), ['fresh-libs'])
})

test('slow reads capture viewCache tokens and reject stale write-backs after prefix invalidation, delete, clear, or newer writes', () => {
  clearViewCache()

  // 1. Cold-cache slow read (key not in store yet when invalidateViewCache runs).
  const coldCollectionToken = captureViewCacheToken('page:collections:split')
  const unrelatedUsersToken = captureViewCacheToken('page:users')
  invalidateViewCache(['page:collections'])
  assert.equal(isViewCacheTokenCurrent(coldCollectionToken), false)
  assert.equal(setCachedViewIfCurrent('page:collections:split', { stale: true }, coldCollectionToken), false)
  assert.equal(getCachedView('page:collections:split'), undefined)

  // Unrelated prefix invalidation does not block unrelated slow reads.
  assert.equal(isViewCacheTokenCurrent(unrelatedUsersToken), true)
  assert.equal(setCachedViewIfCurrent('page:users', { page: 0, items: ['u1'], total: 1 }, unrelatedUsersToken), true)
  assert.deepEqual(getCachedView('page:users'), { page: 0, items: ['u1'], total: 1 })

  // 2. Warm-cache slow read invalidated by prefix mid-flight.
  setCachedView('page:media:root', { libraries: ['old'] })
  const warmMediaToken = captureViewCacheToken('page:media:root')
  invalidateViewCache(['page:media:'])
  assert.equal(setCachedViewIfCurrent('page:media:root', { libraries: ['stale-in-flight'] }, warmMediaToken), false)
  assert.equal(getCachedView('page:media:root'), undefined)

  // 3. Direct deleteCachedView (e.g. invalidateDashboardCache) rejects in-flight dashboard write-back.
  setCachedView('page:dashboard', { counts: { MovieCount: 1 } })
  const dashboardToken = captureViewCacheToken('page:dashboard')
  invalidateDashboardCache()
  assert.equal(setCachedViewIfCurrent('page:dashboard', { counts: { MovieCount: 1 } }, dashboardToken), false)
  assert.equal(getCachedView('page:dashboard'), undefined)

  // 4. Overlapping reads: faster newer write supersedes older slow read token.
  const slowToken = captureViewCacheToken('page:dashboard')
  const fastToken = captureViewCacheToken('page:dashboard')
  assert.equal(setCachedViewIfCurrent('page:dashboard', { counts: { MovieCount: 10 } }, fastToken), true)
  assert.equal(setCachedViewIfCurrent('page:dashboard', { counts: { MovieCount: 2 } }, slowToken), false)
  assert.deepEqual(getCachedView('page:dashboard'), { counts: { MovieCount: 10 } })

  // 5. Session clear rejects all tokens from the previous epoch.
  const preLogoutToken = captureViewCacheToken('page:metadata:default')
  clearViewCache()
  assert.equal(setCachedViewIfCurrent('page:metadata:default', { Items: ['private'] }, preLogoutToken), false)
  assert.equal(getCachedView('page:metadata:default'), undefined)
})

test('global admin event dispatch invalidates media, home, collections, and metadata caches even when pages are unmounted', () => {
  for (const eventType of ['MetadataRefreshCompleted', 'LibraryChanged', 'AdminEventsReconnected']) {
    clearViewCache()
    setCachedView('page:media:root', { libraries: ['m'] })
    setCachedView('page:home', { resume: ['h'] })
    setCachedView('page:collections:split', { autoCollections: ['c'] })
    setCachedView('page:metadata:default', { Items: ['i'] })
    setCachedView('page:users', { items: ['u'] })

    applyAdminEventCacheInvalidation({ MessageType: 'KeepAlive' })
    assert.deepEqual(getCachedView('page:media:root'), { libraries: ['m'] })

    applyAdminEventCacheInvalidation({ MessageType: eventType })
    assert.equal(getCachedView('page:media:root'), undefined)
    assert.equal(getCachedView('page:home'), undefined)
    assert.equal(getCachedView('page:collections:split'), undefined)
    assert.equal(getCachedView('page:metadata:default'), undefined)
    assert.deepEqual(getCachedView('page:users'), { items: ['u'] })
  }
  clearViewCache()
})
