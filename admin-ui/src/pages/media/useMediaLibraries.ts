import { useEffect, useState } from 'react'
import { api, type ItemCounts } from '../../api'
import { getCachedView, setCachedView } from '../../lib/viewCache'
import { libraryKey, MEDIA_ROOT_CACHE_KEY, type Library, type MediaRootCache } from './mediaViews'

export function useMediaLibraries() {
  const rootCache = getCachedView<MediaRootCache>(MEDIA_ROOT_CACHE_KEY)
  const [libraries, setLibraries] = useState<Library[]>(() => rootCache?.libraries || [])
  const [counts, setCounts] = useState<ItemCounts | null>(() => rootCache?.counts || null)
  const [errorMsg, setErrorMsg] = useState('')

  useEffect(() => {
    let active = true
    Promise.all([
      api.getUserViews(api.getCurrentUserId()),
      api.getItemCounts(),
    ]).then(([viewsResult, c]) => {
      if (!active) return
      const libs: Library[] = (viewsResult.Items || []).map(view => ({
        Id: view.Id,
        Name: view.Name,
        CollectionType: view.CollectionType || 'mixed',
      }))
      const nextKey = libraryKey(libs)
      setLibraries(prev => libraryKey(prev) === nextKey ? prev : libs)
      setCounts(c)
      const prev = getCachedView<MediaRootCache>(MEDIA_ROOT_CACHE_KEY)
      setCachedView<MediaRootCache>(MEDIA_ROOT_CACHE_KEY, {
        libraries: libs,
        counts: c,
        librarySections: prev?.librarySections.filter(section => libs.some(lib => lib.Id === section.library.Id)) ?? [],
      })
    }).catch(error => {
      if (active) setErrorMsg(error instanceof Error ? error.message : '媒体页面初始化失败')
    })
    return () => { active = false }
  }, [])

  return { rootCache, libraries, counts, errorMsg, setErrorMsg }
}
