import { watchSocket } from '../lib/socket.js'
import { invalidateViewCache } from '../lib/viewCache.js'
import { currentUserId, getOrCreateDeviceId, isAuthenticated, onSessionReset, socketUrl } from './session.js'
import { usersClient } from './clients/users.js'

export interface AdminWsEvent {
  MessageType: string
  Data?: Record<string, unknown>
  MessageId?: string
}

type AdminEventListener = (event: AdminWsEvent) => void

export const ADMIN_MEDIA_CACHE_PREFIXES = ['page:media:', 'page:home', 'page:collections', 'page:metadata:']

const adminEventListeners = new Set<AdminEventListener>()
let adminWs: ReturnType<typeof watchSocket> | undefined
let adminWsIdleCloseTimer: number | undefined

export function applyAdminEventCacheInvalidation(event: AdminWsEvent): void {
  if (
    event.MessageType === 'MetadataRefreshCompleted' ||
    event.MessageType === 'LibraryChanged' ||
    event.MessageType === 'AdminEventsReconnected'
  ) {
    invalidateViewCache(ADMIN_MEDIA_CACHE_PREFIXES)
  }
}

function dispatchAdminEvent(event: AdminWsEvent) {
  applyAdminEventCacheInvalidation(event)
  adminEventListeners.forEach(fn => fn(event))
}

function socketNotice(reason = '') {
  window.dispatchEvent(new CustomEvent('linlang:socket', { detail: reason }))
}

function closeAdminEventsSocket() {
  if (adminWsIdleCloseTimer !== undefined) window.clearTimeout(adminWsIdleCloseTimer)
  adminWsIdleCloseTimer = undefined
  adminWs?.stop()
  adminWs = undefined
}

onSessionReset(() => {
  closeAdminEventsSocket()
  adminEventListeners.clear()
})

export function retryAdminEvents() {
  adminWs?.retry()
}

export function subscribeAdminEvents(listener: AdminEventListener): () => void {
  adminEventListeners.add(listener)
  window.clearTimeout(adminWsIdleCloseTimer)
  adminWsIdleCloseTimer = undefined
  if (!adminWs && isAuthenticated()) {
    adminWs = watchSocket({
      url: () => socketUrl('/socket', { deviceId: getOrCreateDeviceId() }),
      probe: () => usersClient.getUser(currentUserId()),
      state: (status, reason) => socketNotice(status === 'paused' ? reason : ''),
      opened: reconnect => {
        if (reconnect) dispatchAdminEvent({ MessageType: 'AdminEventsReconnected' })
      },
      message: data => {
        let event: AdminWsEvent
        try { event = JSON.parse(data) } catch { return }
        if (typeof event?.MessageType === 'string') dispatchAdminEvent(event)
      },
    })
  }
  return () => {
    adminEventListeners.delete(listener)
    if (!adminEventListeners.size) {
      adminWsIdleCloseTimer = window.setTimeout(() => {
        if (!adminEventListeners.size) {
          closeAdminEventsSocket()
          socketNotice()
        }
      }, 300)
    }
  }
}
