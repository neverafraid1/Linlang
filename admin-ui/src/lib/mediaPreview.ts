import type { BaseItem } from '../api/models/media.js'
import { authGeneration, currentUserId } from '../api/session.js'
import { getCachedView, setCachedView } from './viewCache.js'

const key = 'page:media:parentPreviews'
type Preview = { userId: string; authGeneration: number; item: BaseItem }

export function rememberParentPreview(item: BaseItem) {
  const userId = currentUserId()
  if (!userId) return
  const previews = getCachedView<Map<string, Preview>>(key) ?? new Map<string, Preview>()
  previews.delete(item.Id)
  previews.set(item.Id, { userId, authGeneration, item })
  if (previews.size > 20) {
    const oldest = previews.keys().next().value
    if (oldest !== undefined) previews.delete(oldest)
  }
  setCachedView(key, previews)
}

export function readParentPreview(id?: string): BaseItem | null {
  const userId = currentUserId()
  if (!id || !userId) return null
  const preview = getCachedView<Map<string, Preview>>(key)?.get(id)
  return preview?.userId === userId && preview.authGeneration === authGeneration && preview.item.Id === id
    ? preview.item : null
}
