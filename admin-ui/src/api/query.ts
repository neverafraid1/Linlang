export function queryString(params: Record<string, string | number | boolean | undefined | null>): string {
  const qs = new URLSearchParams()
  Object.entries(params).forEach(([key, value]) => {
    if (value === undefined || value === null || value === '') return
    qs.set(key, String(value))
  })
  const text = qs.toString()
  return text ? `?${text}` : ''
}
