import { AUTH_STORAGE_KEY, readIdentity, safeStorage, storeIdentity, type Identity } from '../lib/storage.js'
import { clearViewCache } from '../lib/viewCache.js'
import { encodePathSegment } from '../lib/urls.js'
import { queryString } from './query.js'
import type { CachedUserSummary } from './models/index.js'

export function getOrCreateDeviceId(): string {
  const storageKey = 'linlang-admin-device-id'
  let deviceId = safeStorage.getItem(storageKey)
  if (!deviceId) {
    deviceId = typeof globalThis.crypto?.randomUUID === 'function'
      ? globalThis.crypto.randomUUID()
      : `${Date.now().toString(36)}-${Math.random().toString(36).slice(2)}`
    safeStorage.setItem(storageKey, deviceId)
  }
  return deviceId
}

export let authGeneration = 0
let identity: Identity | null | undefined
let persisted: string
let detached = false
let summary: CachedUserSummary | null = null

const resetListeners = new Set<() => void>()

export function onSessionReset(listener: () => void): () => void {
  resetListeners.add(listener)
  return () => {
    resetListeners.delete(listener)
  }
}

function resetSession() {
  authGeneration++
  resetListeners.forEach(listener => listener())
  clearViewCache()
  summary = null
  identity = null
}

export function checkIdentity() {
  if (detached) return false
  const stored = readIdentity()
  if (identity === undefined) {
    identity = stored
    persisted = JSON.stringify(stored)
  } else if (persisted !== JSON.stringify(stored)) {
    // Never adopt new credentials while an old component or continuation
    // could still issue a write. Only a fresh document can use the new login.
    detached = true
    resetSession()
    if (typeof window !== 'undefined') {
      window.dispatchEvent(new Event('linlang:session-ended'))
      window.location.replace('/web/')
    }
    return false
  }
  return true
}

export function watchIdentity() {
  checkIdentity()
  window.addEventListener('storage', event => {
    if (event.key === null || event.key === AUTH_STORAGE_KEY) checkIdentity()
  })
  window.addEventListener('pageshow', checkIdentity)
  document.addEventListener('visibilitychange', checkIdentity)
}

export function assertCurrent(generation = authGeneration) {
  if (!checkIdentity() || generation !== authGeneration) throw new DOMException('登录身份已变更', 'AbortError')
  return identity ?? null
}

// Bind multi-request actions to the initiating login, including same-user logins.
export function captureSession() {
  assertCurrent()
  const generation = authGeneration
  return () => checkIdentity() && generation === authGeneration
}

export function changeIdentity(next: Identity | null) {
  resetSession()
  storeIdentity(next)
  identity = next
  const stored = readIdentity()
  // A blocked write leaves the new session in memory only. Never pin some
  // other tab's concurrent login as this document's storage snapshot.
  persisted = JSON.stringify(stored ? next : null)
  assertCurrent()
}

export function socketUrl(path: string, params: Record<string, string> = {}) {
  assertCurrent()
  if (!identity) throw new Error('请重新登录')
  const protocol = window.location.protocol === 'https:' ? 'wss:' : 'ws:'
  return `${protocol}//${window.location.host}${path}${queryString({ api_key: identity.token, ...params })}`
}

export function logSocketUrl(name: string) {
  return socketUrl(`/System/Logs/${encodePathSegment(name)}/Stream`)
}

export function getAuthHeader(token?: string): string {
  const deviceId = getOrCreateDeviceId()
  const base = `MediaBrowser Client="Linlang Admin", Device="Browser", DeviceId="${deviceId}", Version="1.0"`
  return token ? `${base}, Token="${token}"` : base
}

export function currentUserId(): string {
  return checkIdentity() ? identity?.userId ?? '' : ''
}

export function imageUrl(path: string): string {
  if (!/^\/(Items|Users|Images)\//.test(path)) throw new Error('图片必须使用站内地址')
  if (!checkIdentity() || !identity) return path
  const [base, query] = path.split('?')
  const params = new URLSearchParams(query)
  params.set('api_key', identity.token)
  return `${base}?${params}`
}

export function remoteImageUrl(url?: string | null) {
  return url?.trim() ? imageUrl(`/Images/Remote${queryString({ ImageUrl: url })}`) : null
}

export function getStoredAuth(): Readonly<Identity> | null {
  return checkIdentity() ? identity ?? null : null
}

export function isAuthenticated() {
  return !!getStoredAuth()
}

export function getCurrentSummary() {
  return summary?.id === currentUserId() ? summary : null
}

export function setCurrentSummary(value: CachedUserSummary | null) {
  summary = value
}
