import type { BaseItem, ItemCounts, Library as ApiLibrary } from '../../api'
import type { PageSnapshot } from '../../lib/paginatedQuery'
import { getCachedView, setCachedView } from '../../lib/viewCache.js'

export const PAGE_SIZE = 50

export type Library = Pick<ApiLibrary, 'Id' | 'Name' | 'CollectionType'>

interface LibrarySection {
  library: Library
  items: BaseItem[]
  total: number
  page: number
}

export interface MediaRows {
  grid: BaseItem[]
  sections: LibrarySection[]
}

interface MediaViewSnapshot extends PageSnapshot<MediaRows> {
  scrollTop: number
}

export interface MediaRootCache {
  libraries: Library[]
  counts: ItemCounts | null
  librarySections: LibrarySection[]
}

export const MEDIA_ROOT_CACHE_KEY = 'page:media:root'
const MEDIA_SNAPSHOTS_CACHE_KEY = 'page:media:snapshots'

export function getSharedSnapshots(): Map<string, MediaViewSnapshot> {
  let map = getCachedView<Map<string, MediaViewSnapshot>>(MEDIA_SNAPSHOTS_CACHE_KEY)
  if (!map) {
    map = new Map<string, MediaViewSnapshot>()
    setCachedView(MEDIA_SNAPSHOTS_CACHE_KEY, map)
  }
  return map
}

export function mediaScrollContainer(): HTMLElement | null {
  return document.querySelector<HTMLElement>('.admin-main')
}

export function libraryKey(libraries: Library[]) {
  return libraries.map(l => `${l.Id}:${l.Name}:${l.CollectionType}`).join('|')
}
