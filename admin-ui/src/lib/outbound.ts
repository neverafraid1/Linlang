export interface OutboundUrlOptions {
  /** Allowed URL schemes (default: HTTP and HTTPS). */
  protocols?: readonly ('http:' | 'https:')[]
  /** Whether query strings (`?a=b`) are allowed (default: false). */
  allowQuery?: boolean
  /** Whether fragment hashes (`#part`) are allowed (default: false). */
  allowHash?: boolean
  /** Whether `..` / `%2e%2e` path traversal segments are rejected (default: false). */
  rejectDotDot?: boolean
}

export interface OutboundOriginOptions extends OutboundUrlOptions {
  /** Whether blank/whitespace input returns `''` instead of `null` (default: true). */
  allowEmpty?: boolean
}

const RFC_HEADER_NAME_RE = /^[!#$%&'*+\-.^_`|~0-9A-Za-z]+$/
const HEADER_VALUE_CTL_RE = /[\u0000-\u0008\u000a-\u001f\u007f]/

/**
 * Parses and validates an outbound HTTP(S) URL strictly before URL normalization
 * can discard empty userinfo, backslashes, or traversal segments.
 */
export function parseOutboundUrl(raw: string, options: OutboundUrlOptions = {}): URL | null {
  const {
    protocols = ['http:', 'https:'],
    allowQuery = false,
    allowHash = false,
    rejectDotDot = false,
  } = options
  if (/[\p{Cc}\\]/u.test(raw)) return null
  const value = raw.trim()
  if (!value) return null
  if (!allowQuery && value.includes('?')) return null
  if (!allowHash && value.includes('#')) return null
  const match = /^(https?):\/\/([^/?#]+)/i.exec(value)
  if (!match) return null
  const scheme = `${match[1].toLowerCase()}:` as 'http:' | 'https:'
  if (!protocols.includes(scheme)) return null
  const authority = match[2]
  if (authority.includes('@')) return null
  if (rejectDotDot && /\/(?:\.|%2e){2}(?:\/|$)/i.test(value)) return null
  try {
    const parsed = new URL(value)
    if (!protocols.includes(parsed.protocol as 'http:' | 'https:')) return null
    if (!parsed.hostname || parsed.username || parsed.password) return null
    if (!allowQuery && parsed.search) return null
    if (!allowHash && parsed.hash) return null
    return parsed
  } catch {
    return null
  }
}

/**
 * Extracts the canonical origin (`scheme://host[:port]`) of an outbound URL.
 * Returns `''` for blank input when `allowEmpty` is true (default), or `null` on invalid input.
 */
export function parseOutboundOrigin(raw: string, options: OutboundOriginOptions = {}): string | null {
  const { allowEmpty = true, ...urlOptions } = options
  if (/[\p{Cc}\\]/u.test(raw)) return null
  const value = raw.trim()
  if (!value) return allowEmpty ? '' : null
  const parsed = parseOutboundUrl(value, urlOptions)
  return parsed ? parsed.origin : null
}

export interface ParseCustomHeadersResult {
  headers: Record<string, string>
  error?: string
}

/**
 * Parses newline-separated `Header-Name: value` custom headers.
 * Enforces RFC 9110 header name tokens, rejects control characters and empty values,
 * and rejects case-insensitive duplicate header names without echoing secret values.
 */
export function parseCustomHeadersText(text: string): ParseCustomHeadersResult {
  const entries: Array<[string, string]> = []
  const seenLower = new Set<string>()
  for (const [index, line] of text.split(/\r?\n/).entries()) {
    if (!line.trim()) continue
    const colon = line.indexOf(':')
    if (colon < 1) {
      return { headers: {}, error: `第 ${index + 1} 行请求头格式错误，请按 Header-Name: value 填写` }
    }
    const name = line.slice(0, colon).trim()
    const value = line.slice(colon + 1).trim()
    if (!RFC_HEADER_NAME_RE.test(name) || !value || HEADER_VALUE_CTL_RE.test(value)) {
      return { headers: {}, error: `第 ${index + 1} 行请求头格式错误，请按 Header-Name: value 填写` }
    }
    const lower = name.toLowerCase()
    if (seenLower.has(lower)) {
      return { headers: {}, error: `第 ${index + 1} 行请求头名称重复（不区分大小写）` }
    }
    seenLower.add(lower)
    entries.push([name, value])
  }
  return { headers: Object.fromEntries(entries) }
}
