export async function collectAllPages<T>(
  fetchPage: (offset: number, limit: number, signal?: AbortSignal) => Promise<{ Items: T[]; TotalRecordCount: number }>,
  pageSize: number,
  maxPages = 500,
  signal?: AbortSignal,
): Promise<T[]> {
  const items: T[] = []
  const seen = new Set<string>()
  for (let page = 0; page < maxPages; page++) {
    if (signal?.aborted) throw signal.reason ?? new DOMException('Aborted', 'AbortError')
    const result = await fetchPage(items.length, pageSize, signal)
    if (signal?.aborted) throw signal.reason ?? new DOMException('Aborted', 'AbortError')
    if (!Number.isSafeInteger(result.TotalRecordCount) || result.TotalRecordCount < 0
      || !Array.isArray(result.Items) || result.Items.length > pageSize) throw new Error('分页响应无效')
    const signature = JSON.stringify(result.Items.map(item =>
      item && typeof item === 'object' && 'Id' in item ? item.Id : item))
    if (seen.has(signature)) throw new Error('分页内容重复，请重新加载')
    seen.add(signature)
    items.push(...result.Items)
    if (items.length === result.TotalRecordCount) return items
    if (!result.Items.length || items.length > result.TotalRecordCount) throw new Error('分页数据不完整，请重新加载')
  }
  throw new Error('超过分页上限，列表不完整')
}

export function pageAfterRemoval(page: number, currentLength: number) {
  return currentLength === 1 && page > 0 ? page - 1 : page
}

export function fallbackNonEmptyPage(
  page: number,
  itemCount: number,
  totalCount: number,
  pageSize: number,
): number | null {
  if (page <= 0 || itemCount > 0 || totalCount <= 0 || pageSize <= 0) return null
  const lastValidPage = Math.max(0, Math.ceil(totalCount / pageSize) - 1)
  return lastValidPage !== page ? lastValidPage : null
}
