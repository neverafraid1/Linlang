import { invalidSession, NetworkError, responseError } from '../lib/httpError.js'
import { clearViewCache } from '../lib/viewCache.js'
import { encodePathSegment } from '../lib/urls.js'
import {
  assertCurrent, authGeneration, changeIdentity, getAuthHeader, setCurrentSummary,
} from './session.js'

export { queryString } from './query.js'

export const BASE = ''  // 相对路径，生产环境和开发代理都能用

export async function authenticatedFetch(path: string, init: RequestInit = {}) {
  const generation = authGeneration
  const identity = assertCurrent(generation)
  const headers = new Headers(init.headers)
  headers.set('X-Emby-Authorization', getAuthHeader(identity?.token))
  let res: Response
  try {
    res = await fetch(`${BASE}${path}`, { ...init, headers })
  } catch (error) {
    assertCurrent(generation)
    if (error instanceof TypeError && !init.signal?.aborted) throw new NetworkError(error.message)
    throw error
  }
  assertCurrent(generation)
  if (!res.ok) {
    const error = await responseError(res)
    assertCurrent(generation)
    if (identity && path !== '/Users/AuthenticateByName') {
      if (invalidSession(path, error)) {
        changeIdentity(null)
        if (window.location.pathname !== '/web/login') window.location.assign('/web/login')
      } else if (res.status === 403) {
        clearViewCache()
        setCurrentSummary(null)
        if (typeof window !== 'undefined') window.dispatchEvent(new CustomEvent('linlang:forbidden', {
          detail: { message: error.message, profile: path === `/Users/${encodePathSegment(identity.userId)}` },
        }))
      }
    }
    throw error
  }
  return { res, generation }
}

export async function readBody<T>(body: Promise<T>, generation = authGeneration): Promise<T> {
  const result = await body
  assertCurrent(generation)
  return result
}

async function send(method: string, path: string, body?: unknown, signal?: AbortSignal) {
  const headers: Record<string, string> = { Accept: 'application/json' }
  if (body !== undefined) headers['Content-Type'] = 'application/json'
  const { res, generation } = await authenticatedFetch(path, {
    method,
    signal,
    headers,
    body: body === undefined ? undefined : JSON.stringify(body),
  })
  assertCurrent(generation)
  return { res, generation }
}

export async function requestVoid(method: string, path: string, body?: unknown): Promise<void> {
  await send(method, path, body)
}

export async function requestOptionalJson<T>(
  method: string, path: string, body?: unknown, signal?: AbortSignal,
): Promise<T | null> {
  const { res, generation } = await send(method, path, body, signal)
  if (res.status === 204) return null
  const text = await readBody(res.text(), generation)
  if (!text.trim()) return null
  try {
    return JSON.parse(text) as T
  } catch {
    throw new Error(`服务器为 ${path} 返回了无效的 JSON`)
  }
}

export async function requestJson<T>(
  method: string, path: string, body?: unknown, signal?: AbortSignal,
): Promise<T> {
  const result = await requestOptionalJson<T>(method, path, body, signal)
  if (result === null) throw new Error(`服务器为 ${path} 返回了空响应，需要 JSON 数据`)
  return result
}

export function noBody<T>(method: 'GET' | 'POST' | 'DELETE', path: string) {
  return async (signal?: AbortSignal) => requestJson<T>(method, path, undefined, signal)
}

export function postBody<B, T>(path: string) {
  return async (body: B) => requestJson<T>('POST', path, body)
}

export async function requestBytes(method: string, path: string, body: BodyInit, contentType: string): Promise<void> {
  await authenticatedFetch(path, { method, headers: { 'Content-Type': contentType }, body })
}
