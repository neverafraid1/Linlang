export function isPathSegment(value: string): boolean {
  if (typeof value !== 'string') return false
  // Check the whole segment at each decoding layer, including mixed escapes
  // such as %25%32%46. Literal percent signs in opaque IDs remain legal.
  for (let depth = 0; depth <= 3; depth++) {
    if (!value.trim() || /^\.{1,2}$/.test(value.trim()) || /[\\/\u0000-\u001f\u007f-\u009f]/.test(value)) return false
    if (!/%[0-9a-f]{2}/i.test(value)) return true
    if (/%2e/i.test(value)) return false
    try {
      value = decodeURIComponent(value.replace(/%(?![0-9a-f]{2})/gi, '%25'))
    } catch {
      return false
    }
  }
  return false
}

export function encodePathSegment(value: string | number): string {
  if (typeof value === 'number' && (!Number.isSafeInteger(value) || value < 0)) {
    throw new Error('无效的 URL 数值路径段')
  }
  const raw = typeof value === 'number' ? String(value) : value
  if (!isPathSegment(raw)) {
    throw new Error('无效的 URL 路径段')
  }
  return encodeURIComponent(raw)
}

export function mediaId(value: string | null): string | null {
  if (!value || !/^[1-9]\d{0,18}$/.test(value)) return null
  return BigInt(value) <= 9223372036854775807n ? value : null
}

export function mediaParents(values: string[]): string[] | null {
  return values.length <= 16 && values.every(mediaId) ? values : null
}

export function activationUrl(provider: 'trakt' | 'ducklog', raw: string, code: string): string | null {
  try {
    const url = new URL(raw)
    const origins = provider === 'trakt'
      ? ['https://trakt.tv', 'https://auth.trakt.tv']
      : ['https://ducklog.feifeiduck.cn']
    if (url.username || url.password || !origins.includes(url.origin)
      || url.protocol !== 'https:' || !/^\/activate\/?$/.test(url.pathname)) return null
    if (provider === 'ducklog') url.searchParams.set('code', code.trim())
    return url.href
  } catch {
    return null
  }
}
