// Lightweight in-memory SWR view cache for the current browser tab session.
// Cleared automatically on logout / 401 so switching users never leaks data.

export const LIBRARIES_CACHE_KEY = 'page:libraries'

export interface Snapshot<T> {
  value: T
  current: () => boolean
  sameSession: () => boolean
}

export interface ViewCacheToken {
  readonly key: string
  readonly epoch: number
  readonly capturedAt: number
}

const MAX_PREFIX_INVALIDATION_LOG = 128

let sessionEpoch = 0
let invalidationSeq = 0
let floorSeq = 0
const store = new Map<string, unknown>()
const pending = new Map<string, Promise<Snapshot<unknown>>>()
const keyUpdatedAt = new Map<string, number>()
const prefixInvalidations: Array<{ seq: number; prefixes: readonly string[] }> = []

// A shared read owns the cache entry until a mutation, invalidation or logout.
// Detaching it allows the next subscriber to start a fresh request immediately.
export function readView<T>(key: string, fetchView: () => Promise<T>, refresh = false): Promise<Snapshot<T>> {
  const existing = pending.get(key)
  if (existing && !refresh) return existing as Promise<Snapshot<T>>
  const epoch = sessionEpoch
  const request: Promise<Snapshot<T>> = fetchView().then(value => {
    const accepted = sessionEpoch === epoch && pending.get(key) === request
    if (accepted) {
      store.set(key, value)
      keyUpdatedAt.set(key, ++invalidationSeq)
    }
    return {
      value,
      current: () => sessionEpoch === epoch && accepted && store.get(key) === value,
      sameSession: () => sessionEpoch === epoch,
    }
  }).finally(() => {
    if (pending.get(key) === request) pending.delete(key)
  })
  pending.set(key, request)
  return request
}

export function getCachedView<T>(key: string): T | undefined {
  return store.get(key) as T | undefined
}

export function captureViewCacheToken(key: string): ViewCacheToken {
  return {
    key,
    epoch: sessionEpoch,
    capturedAt: invalidationSeq,
  }
}

export function isViewCacheTokenCurrent(token: ViewCacheToken, key = token.key): boolean {
  if (token.key !== key || token.epoch !== sessionEpoch || token.capturedAt < floorSeq) {
    return false
  }
  if ((keyUpdatedAt.get(key) ?? 0) > token.capturedAt) {
    return false
  }
  for (const entry of prefixInvalidations) {
    if (entry.seq > token.capturedAt && entry.prefixes.some(prefix => key.startsWith(prefix))) {
      return false
    }
  }
  return true
}

export function setCachedView<T>(key: string, value: T): void {
  pending.delete(key)
  store.set(key, value)
  keyUpdatedAt.set(key, ++invalidationSeq)
}

export function setCachedViewIfCurrent<T>(key: string, value: T, token: ViewCacheToken): boolean {
  if (!isViewCacheTokenCurrent(token, key)) return false
  setCachedView(key, value)
  return true
}

export function deleteCachedView(key: string): void {
  pending.delete(key)
  store.delete(key)
  keyUpdatedAt.set(key, ++invalidationSeq)
}

export function invalidateViewCache(prefixes: string[]): void {
  if (!prefixes.length) return
  const seq = ++invalidationSeq
  for (const key of new Set([...store.keys(), ...pending.keys()])) {
    if (prefixes.some(prefix => key.startsWith(prefix))) {
      pending.delete(key)
      store.delete(key)
      keyUpdatedAt.set(key, seq)
    }
  }
  prefixInvalidations.push({ seq, prefixes: [...prefixes] })
  if (prefixInvalidations.length > MAX_PREFIX_INVALIDATION_LOG) {
    const evicted = prefixInvalidations.shift()
    if (evicted) floorSeq = Math.max(floorSeq, evicted.seq)
  }
}

export function clearViewCache(): void {
  sessionEpoch++
  invalidationSeq++
  floorSeq = invalidationSeq
  pending.clear()
  store.clear()
  keyUpdatedAt.clear()
  prefixInvalidations.length = 0
}

export function invalidateDashboardCache(): void {
  deleteCachedView('page:dashboard')
}

export function invalidateUserMediaStateCaches(): void {
  invalidateViewCache(['page:home', 'page:media:'])
}

const mediaPrefixes = ['page:collections', 'page:smart-curation', 'page:media:', 'page:home']
const libraryPrefixes = [...mediaPrefixes, 'page:enhancements', 'page:metadata:', 'page:dashboard']
const curationPrefixes = [...libraryPrefixes, LIBRARIES_CACHE_KEY, 'page:external-lists']

export function invalidateLibraryRelatedCaches(): void {
  deleteCachedView(LIBRARIES_CACHE_KEY)
  invalidateViewCache(libraryPrefixes)
}

export function invalidateCoverTargetCaches(): void {
  invalidateViewCache([...mediaPrefixes, LIBRARIES_CACHE_KEY])
}

export function invalidateAllCurationCaches(): void {
  invalidateViewCache(curationPrefixes)
}

export function invalidateMigrationCaches(): void {
  invalidateViewCache([...curationPrefixes, 'page:playlists', 'page:users'])
}
