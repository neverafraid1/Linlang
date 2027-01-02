import { useCallback, useEffect, useRef, useState } from 'react'
import { api, type ItemCounts } from '../../api'
import {
  captureViewCacheToken,
  getCachedView,
  setCachedViewIfCurrent,
} from '../../lib/viewCache'
import { libraryKey, MEDIA_ROOT_CACHE_KEY, type Library, type MediaRootCache } from './mediaViews'

export function useMediaLibraries() {
  const rootCache = getCachedView<MediaRootCache>(MEDIA_ROOT_CACHE_KEY)
  const [libraries, setLibraries] = useState<Library[]>(() => rootCache?.libraries || [])
  const [counts, setCounts] = useState<ItemCounts | null>(() => rootCache?.counts || null)
  const [errorMsg, setErrorMsg] = useState('')
  const mountedRef = useRef(true)
  const seqRef = useRef(0)

  const reload = useCallback(() => {
    const seq = ++seqRef.current
    const cacheToken = captureViewCacheToken(MEDIA_ROOT_CACHE_KEY)
    Promise.all([
      api.getUserViews(api.getCurrentUserId()),
      api.getItemCounts(),
    ]).then(([viewsResult, c]) => {
      if (!mountedRef.current || seq !== seqRef.current) return
      const libs: Library[] = (viewsResult.Items || []).map(view => ({
        Id: view.Id,
        Name: view.Name,
        CollectionType: view.CollectionType || 'mixed',
      }))
      const nextKey = libraryKey(libs)
      setLibraries(prev => libraryKey(prev) === nextKey ? prev : libs)
      setCounts(c)
      const prev = getCachedView<MediaRootCache>(MEDIA_ROOT_CACHE_KEY)
      setCachedViewIfCurrent<MediaRootCache>(MEDIA_ROOT_CACHE_KEY, {
        libraries: libs,
        counts: c,
        librarySections: prev?.librarySections.filter(section => libs.some(lib => lib.Id === section.library.Id)) ?? [],
      }, cacheToken)
    }).catch(error => {
      if (mountedRef.current && seq === seqRef.current) {
        setErrorMsg(error instanceof Error ? error.message : '媒体页面初始化失败')
      }
    })
  }, [])

  useEffect(() => {
    mountedRef.current = true
    reload()
    return () => {
      mountedRef.current = false
      seqRef.current += 1
    }
  }, [reload])

  return { rootCache, libraries, counts, errorMsg, setErrorMsg, reload }
}
