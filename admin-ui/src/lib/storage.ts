const fallback = new Map<string, string>()

// Non-sensitive preferences can independently fall back to memory.
export const safeStorage = {
  getItem(key: string) {
    if (fallback.has(key)) return fallback.get(key)!
    try { return localStorage.getItem(key) } catch { return null }
  },
  setItem(key: string, value: string) {
    try {
      localStorage.setItem(key, value)
      fallback.delete(key)
    } catch {
      fallback.set(key, value)
    }
  },
}

export interface Identity {
  token: string
  userId: string
  serverId: string
  epoch: string
}

export const AUTH_STORAGE_KEY = 'linlang-auth'

export function readIdentity(): Identity | null {
  try {
    const raw = localStorage.getItem(AUTH_STORAGE_KEY)
    if (!raw) return null
    const value = JSON.parse(raw) as Identity
    if (typeof value?.token === 'string' && value.token && typeof value.userId === 'string'
      && value.userId && typeof value.serverId === 'string' && typeof value.epoch === 'string') return value
  } catch {
    // Inaccessible or corrupt storage never grants access.
  }
  return null
}

// Publish credentials in one write. A quota failure never pairs an old user
// with a new token. The caller retains the complete session in memory.
export function storeIdentity(next: Identity | null) {
  try {
    if (next) localStorage.setItem(AUTH_STORAGE_KEY, JSON.stringify(next))
    else localStorage.removeItem(AUTH_STORAGE_KEY)
  } catch {
    try {
      localStorage.removeItem(AUTH_STORAGE_KEY)
    } catch {
      // Storage may be disabled entirely.
    }
  }
}
