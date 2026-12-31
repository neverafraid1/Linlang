export class ApiError extends Error {
  constructor(
    readonly status: number,
    message: string,
    readonly code?: string,
    readonly retryAfterMs?: number,
  ) {
    super(message)
    this.name = 'ApiError'
  }
}

export class NetworkError extends Error {}

export function transient(error: unknown): boolean {
  return error instanceof NetworkError || (error instanceof ApiError
    && ([408, 429, 504].includes(error.status) || (error.status === 503 && error.retryAfterMs !== undefined)))
}

export function retryDelay(attempt: number, error?: unknown) {
  const jitter = 1 + Math.random() * 0.25
  return Math.max(error instanceof ApiError ? error.retryAfterMs ?? 0 : 0,
    Math.min(60_000, Math.round(1000 * 2 ** attempt * jitter)))
}

export async function responseError(res: Response): Promise<ApiError> {
  const header = res.headers.get('Retry-After')
  const delay = header === null ? NaN : /^\d+$/.test(header)
    ? Number(header) * 1000 : Date.parse(header) - Date.now()
  const text = await res.text().catch(error => {
    if (error instanceof Error && error.name === 'AbortError') throw error
    // The status (especially a 401) is still authoritative if the body stream breaks.
    return ''
  })
  let message = text || res.statusText || `HTTP ${res.status}`
  let code: string | undefined
  try {
    const body = JSON.parse(text) as Record<string, unknown>
    const detail = body?.message ?? body?.Message ?? body?.error ?? body?.Error
    const kind = body?.code ?? body?.Code ?? body?.errorCode ?? body?.ErrorCode ?? body?.error_code
    if (typeof detail === 'string' && detail.trim()) message = detail
    if (typeof kind === 'string') code = kind
  } catch {
    // Emby also uses plain text errors.
  }
  return new ApiError(res.status, message, code, Number.isFinite(delay) ? Math.max(0, delay) : undefined)
}

export function invalidSession(path: string, error: ApiError): boolean {
  if (path === '/Users/AuthenticateByName') return false
  if (error.status === 401) {
    return !(path.endsWith('/Password') && /^(未授权: )?Current password is incorrect$/.test(error.message))
  }
  return error.status === 403 && ['User account is disabled.', 'This device has been disabled.'].includes(error.message)
}
