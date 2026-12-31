import { watchSocket } from '../lib/socket.js'
import { currentUserId, getOrCreateDeviceId, isAuthenticated, onSessionReset, socketUrl } from './session.js'
import { usersClient } from './clients/users.js'

export interface AdminWsEvent {
  MessageType: string
  Data?: Record<string, unknown>
  MessageId?: string
}

type AdminEventListener = (event: AdminWsEvent) => void

const adminEventListeners = new Set<AdminEventListener>()
let adminWs: ReturnType<typeof watchSocket> | undefined
let adminWsIdleCloseTimer: number | undefined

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
        if (reconnect) adminEventListeners.forEach(fn => fn({ MessageType: 'AdminEventsReconnected' }))
      },
      message: data => {
        let event: AdminWsEvent
        try { event = JSON.parse(data) } catch { return }
        if (typeof event?.MessageType === 'string') adminEventListeners.forEach(fn => fn(event))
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
