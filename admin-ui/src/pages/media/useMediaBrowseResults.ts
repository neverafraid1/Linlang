import { useCallback, useEffect, useEffectEvent, useLayoutEffect, useRef } from 'react'
import { api } from '../../api'
import { useFeedback } from '../../components/Feedback'
import { mapSettledWithConcurrency } from '../../concurrency'
import { usePaginatedQuery } from '../../lib/usePaginatedQuery'
import {
  captureViewCacheToken,
  getCachedView,
  setCachedViewIfCurrent,
} from '../../lib/viewCache'
import { BROWSE_FIELDS, browseParams, includeTypesForLibrary } from './browseParams'
import {
  getSharedSnapshots, mediaScrollContainer, MEDIA_ROOT_CACHE_KEY, PAGE_SIZE,
  type Library, type MediaRootCache, type MediaRows,
} from './mediaViews'
import type { useMediaLibraries } from './useMediaLibraries'
import type { MediaNavigation } from './useMediaNavigation'

export type MediaBrowseResults = ReturnType<typeof useMediaBrowseResults>

export function useMediaBrowseResults(view: MediaNavigation['view'], root: ReturnType<typeof useMediaLibraries>) {
  const { toast } = useFeedback()
  const { rootCache, libraries, counts, errorMsg, setErrorMsg } = root
  const {
    browseViewKey, currentParent, activeLibrary, requestedLibraryId, page, showLibrarySections,
    hierarchyRoutePending, navigationError, sortBy, sortOrder, search,
  } = view
  const parentId = currentParent?.Id
  const parentType = currentParent?.detail.Type
  const sectionRequests = useRef(new Map<string, AbortController>())
  const listController = useRef<AbortController | null>(null)
  const appliedViewKey = useRef<string | null>(null)
  const activeBrowseKeyRef = useRef<string | null>(null)
  useLayoutEffect(() => {
    activeBrowseKeyRef.current = browseViewKey
    return () => { activeBrowseKeyRef.current = null }
  }, [browseViewKey])

  const browse = usePaginatedQuery<MediaRows>(browseViewKey, page, showLibrarySections && rootCache ? {
    queryKey: browseViewKey,
    page,
    items: { grid: [], sections: rootCache.librarySections },
    total: rootCache.librarySections.reduce((sum, section) => sum + section.total, 0),
  } : undefined)
  const { begin: beginBrowse, update: updateBrowse, restore: restoreBrowse } = browse
  const visible = navigationError || hierarchyRoutePending ? null : browse.current
  const items = visible?.items.grid ?? []
  const librarySections = visible?.items.sections ?? []
  const total = visible?.total ?? 0
  const loading = !navigationError && (hierarchyRoutePending || browse.loading)

  function rememberCurrentView() {
    if (!visible) return
    const snapshots = getSharedSnapshots()
    snapshots.set(browseViewKey, {
      ...visible,
      scrollTop: mediaScrollContainer()?.scrollTop || 0,
    })
    if (snapshots.size > 20) {
      const oldest = snapshots.keys().next().value
      if (oldest !== undefined) snapshots.delete(oldest)
    }
  }

  function restoreViewSnapshot() {
    if (appliedViewKey.current === browseViewKey) return
    appliedViewKey.current = browseViewKey
    const snapshot = getSharedSnapshots().get(browseViewKey)
    if (!snapshot) return
    restoreBrowse(snapshot)
    window.requestAnimationFrame(() => {
      window.requestAnimationFrame(() => {
        if (activeBrowseKeyRef.current === browseViewKey) mediaScrollContainer()?.scrollTo({ top: snapshot.scrollTop })
      })
    })
  }

  const fetchLibrarySection = useCallback((library: Library, startIndex: number, signal: AbortSignal) => {
    const userId = api.getCurrentUserId()
    return api.getItems({
      ...(userId ? { UserId: userId } : {}),
      Recursive: false,
      ParentId: library.Id,
      SortBy: sortBy,
      SortOrder: sortOrder,
      StartIndex: startIndex,
      Limit: PAGE_SIZE,
      Fields: BROWSE_FIELDS,
      IncludeItemTypes: includeTypesForLibrary(library),
      ExcludeItemTypes: 'Folder,CollectionFolder',
    }, signal)
  }, [sortBy, sortOrder])

  const cancelReads = useCallback(() => {
    listController.current?.abort()
    sectionRequests.current.forEach(controller => controller.abort())
    sectionRequests.current.clear()
  }, [])

  const loadLibrarySections = useCallback(() => {
    const request = beginBrowse()
    const cacheToken = captureViewCacheToken(MEDIA_ROOT_CACHE_KEY)
    cancelReads()
    const controller = new AbortController()
    listController.current = controller
    if (!libraries.length) {
      request.commit({ items: { grid: [], sections: [] }, total: 0 })
      return
    }
    setErrorMsg('')
    mapSettledWithConcurrency(libraries, 4, async library => {
      controller.signal.throwIfAborted()
      const data = await fetchLibrarySection(library, 0, controller.signal)
      return {
        library,
        items: data.Items || [],
        total: data.TotalRecordCount || 0,
        page: 0,
      }
    })
      .then(results => {
        if (!request.current() || controller.signal.aborted) return
        const sections = results.flatMap(result => result.status === 'fulfilled' ? [result.value] : [])
        request.commit({
          items: { grid: [], sections },
          total: sections.reduce((sum, section) => sum + section.total, 0),
        })
        if (sortBy === 'SortName' && sortOrder === 'Ascending') {
          const prev = getCachedView<MediaRootCache>(MEDIA_ROOT_CACHE_KEY)
          setCachedViewIfCurrent<MediaRootCache>(MEDIA_ROOT_CACHE_KEY, {
            libraries: prev?.libraries || libraries,
            counts: prev?.counts || counts,
            librarySections: sections,
          }, cacheToken)
        }
        const failure = results.find(result => result.status === 'rejected')
        setErrorMsg(failure ? '部分媒体库加载失败，请刷新重试' : '')
      })
      .catch(error => {
        if (!controller.signal.aborted) request.fail(error instanceof Error ? error.message : '加载媒体库失败')
      })
  }, [beginBrowse, libraries, counts, sortBy, sortOrder, fetchLibrarySection, cancelReads, setErrorMsg])

  async function loadLibrarySectionPage(library: Library, pageNum: number) {
    sectionRequests.current.get(library.Id)?.abort()
    const controller = new AbortController()
    sectionRequests.current.set(library.Id, controller)
    try {
      const data = await fetchLibrarySection(library, pageNum * PAGE_SIZE, controller.signal)
      if (controller.signal.aborted) return
      updateBrowse(({ items }) => {
        const sections = items.sections.map(section => section.library.Id === library.Id
          ? { ...section, items: data.Items, total: data.TotalRecordCount, page: pageNum }
          : section)
        return { items: { ...items, sections }, total: sections.reduce((sum, section) => sum + section.total, 0) }
      })
    } catch (error) {
      if (!controller.signal.aborted) toast.exception(error, '加载媒体库失败')
    } finally {
      if (!controller.signal.aborted) sectionRequests.current.delete(library.Id)
    }
  }

  const loadItems = useCallback(() => {
    if (hierarchyRoutePending || navigationError) return
    const request = beginBrowse()
    setErrorMsg('')
    const params = browseParams({
      page, parentId, parentType, activeLibrary, requestedLibraryId, search, sortBy, sortOrder,
      userId: api.getCurrentUserId(),
    })

    cancelReads()
    const controller = new AbortController()
    listController.current = controller
    api.getItems(params, controller.signal)
      .then(d => {
        if (!request.current() || controller.signal.aborted) return
        request.commit({ items: { grid: d.Items, sections: [] }, total: d.TotalRecordCount })
      })
      .catch(error => {
        if (!controller.signal.aborted) request.fail(error instanceof Error ? error.message : '加载媒体失败')
      })
  }, [beginBrowse, page, hierarchyRoutePending, navigationError, sortBy, sortOrder, search,
    parentId, parentType, activeLibrary, requestedLibraryId, cancelReads, setErrorMsg])

  const reload = showLibrarySections ? loadLibrarySections : loadItems

  // Read the latest snapshot and counts without restarting a query when they update.
  const enterView = useEffectEvent(() => {
    restoreViewSnapshot()
    reload()
  })

  useEffect(() => {
    if (!navigationError && !hierarchyRoutePending) enterView()
    return cancelReads
  }, [browseViewKey, hierarchyRoutePending, navigationError, showLibrarySections, cancelReads])

  const reloadIfActive = useCallback(() => {
    if (activeBrowseKeyRef.current === browseViewKey) reload()
  }, [browseViewKey, reload])

  function refresh(retryNavigation: () => void) {
    getSharedSnapshots().clear()
    if (navigationError) retryNavigation()
    else reloadIfActive()
  }

  const totalPages = Math.ceil(total / PAGE_SIZE)
  const hasVisibleContent = showLibrarySections
    ? librarySections.some(section => section.items.length > 0)
    : items.length > 0

  return {
    items, librarySections, total, totalPages, loading, hasVisibleContent, hasSnapshot: !!visible,
    error: browse.error, warning: errorMsg, canAct: !!visible && browse.canAct,
    stillActionable: browse.stillActionable, rememberCurrentView, loadLibrarySectionPage,
    reloadIfActive, refresh,
  }
}
