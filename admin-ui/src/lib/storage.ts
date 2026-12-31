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
  epoch?: string
}

const authKey = 'linlang-auth'
const legacyKeys = ['token', 'userId', 'serverId']
export const identityKeys = [authKey, ...legacyKeys]

export function readIdentity(): Identity | null {
  try {
    const token = localStorage.getItem('token')
    const userId = localStorage.getItem('userId')
    if (token !== null || userId !== null) {
      return token && userId ? { token, userId, serverId: localStorage.getItem('serverId') ?? '' } : null
    }
    const raw = localStorage.getItem(authKey)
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
    for (const key of [...legacyKeys, 'linlang-user-summary']) localStorage.removeItem(key)
    if (next) localStorage.setItem(authKey, JSON.stringify(next))
    else localStorage.removeItem(authKey)
  } catch {
    try {
      localStorage.removeItem(authKey)
    } catch {
      // Storage may be disabled entirely.
    }
  }
}
