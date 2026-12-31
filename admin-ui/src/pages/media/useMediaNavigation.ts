import { useEffect, useLayoutEffect, useMemo, useRef, useState, type FormEvent } from 'react'
import { useNavigate, useSearchParams } from 'react-router'
import { api, type BaseItem } from '../../api'
import { useFeedback } from '../../components/Feedback'
import { ITEM_FIELDS, type DetailTab } from '../../components/ItemDetailModal'
import { readParentPreview } from '../../lib/mediaPreview'
import { mediaId, mediaParents } from '../../lib/urls'
import { libraryKey, mediaScrollContainer, type Library } from './mediaViews'

interface NavigationItem {
  Id: string
  detail: BaseItem
}

function withoutNavigationParams(params: URLSearchParams) {
  const next = new URLSearchParams(params)
  for (const key of ['item', 'detail', 'tab', 'parent', 'page']) next.delete(key)
  return next
}

export function validMediaRoute(params: URLSearchParams) {
  return ['library', 'item'].every(key => !params.has(key) || mediaId(params.get(key)))
    && !!mediaParents(params.getAll('parent'))
}

export function isMediaParent(item: BaseItem) {
  return item.Type === 'Series' || item.Type === 'Season' || item.Type === 'BoxSet'
}

export type MediaNavigation = ReturnType<typeof useMediaNavigation>

export function useMediaNavigation(libraries: Library[]) {
  const { toast } = useFeedback()
  const [searchParams, setSearchParams] = useSearchParams()
  const navigate = useNavigate()
  const requestedLibraryId = searchParams.get('library')
  const requestedItemId = searchParams.get('item')
  const initialParentIds = searchParams.getAll('parent')
  const route = useRef({ searchParams, setSearchParams })
  useLayoutEffect(() => {
    route.current = { searchParams, setSearchParams }
  }, [searchParams, setSearchParams])

  const activeLibrary = useMemo(
    () => (requestedLibraryId ? libraries.find(l => l.Id === requestedLibraryId) || null : null),
    [libraries, requestedLibraryId],
  )
  const librariesKey = useMemo(() => libraryKey(libraries), [libraries])
  const [sortBy, setSortBy] = useState('SortName')
  const [boxSetSortBy, setBoxSetSortBy] = useState('Default')
  const [sortOrder, setSortOrder] = useState<'Ascending' | 'Descending'>('Ascending')
  const [search, setSearch] = useState('')
  const [searchInput, setSearchInput] = useState('')
  const [detailModal, setDetailModal] = useState<{
    sourceKey?: string
    id: string
    item?: BaseItem
    full?: boolean
    tab: DetailTab
  } | null>(null)
  const [navigation, setNavigation] = useState<NavigationItem[]>(() => {
    const preview = initialParentIds.length === 1 ? readParentPreview(initialParentIds[0]) : null
    return preview ? [{ Id: preview.Id, detail: preview }] : []
  })
  const [navigationError, setNavigationError] = useState('')
  const deepLinkParent = useRef<BaseItem | null>(null)
  const [navigationAttempt, setNavigationAttempt] = useState(0)

  const currentParent = navigation[navigation.length - 1]
  const parentDetail = currentParent?.detail
  const requestedParentKey = initialParentIds.join('\u001f')
  const navigationKey = navigation.map(parent => parent.Id).join('\u001f')
  const requestedDetailMode = searchParams.get('detail') === '1'
  const requestedTabParam = searchParams.get('tab')
  const requestedDetailTab: DetailTab = requestedTabParam === 'media'
    || requestedTabParam === 'people'
    || requestedTabParam === 'missing'
    || requestedTabParam === 'upcoming'
    || requestedTabParam === 'subtitles'
    || requestedTabParam === 'scrape'
    ? requestedTabParam
    : 'info'
  const entryOrigin = searchParams.get('origin')
  const requestedPageValue = Number.parseInt(searchParams.get('page') || '0', 10)
  const requestedPage = Number.isFinite(requestedPageValue) && requestedPageValue > 0
    ? requestedPageValue
    : 0
  const isBoxSetParent = parentDetail?.Type === 'BoxSet'
  const effectiveSortKey = isBoxSetParent ? boxSetSortBy : sortBy
  const hierarchyRoutePending = !navigationError && navigationKey !== requestedParentKey
  const showLibrarySections = !search && !requestedLibraryId && !requestedParentKey && navigation.length === 0
  const page = showLibrarySections ? 0 : requestedPage
  const browseViewKey = JSON.stringify({
    library: requestedLibraryId || '',
    parents: requestedParentKey,
    parentType: parentDetail?.Type,
    libraryType: activeLibrary?.CollectionType,
    sections: showLibrarySections ? librariesKey : undefined,
    page,
    sortBy: effectiveSortKey,
    sortOrder,
    search,
  })

  useEffect(() => {
    setSearch('')
    setSearchInput('')
  }, [requestedLibraryId])

  useEffect(() => {
    setNavigationError('')
    const parentIds = requestedParentKey ? requestedParentKey.split('\u001f') : []
    if (parentIds.length === 0) {
      setNavigation([])
      return
    }

    setNavigation(current => {
      let matching = 0
      while (matching < current.length
        && matching < parentIds.length
        && current[matching].Id === parentIds[matching]) {
        matching += 1
      }
      return current.slice(0, matching)
    })

    // A plain item link may already have resolved this series or season before the redirect.
    const resolved = deepLinkParent.current
    deepLinkParent.current = null
    if (parentIds.length === 1 && resolved?.Id === parentIds[0]) return
    const controller = new AbortController()
    Promise.all(parentIds.map(id => api.getItem(id, ITEM_FIELDS, controller.signal)))
      .then(parents => {
        if (controller.signal.aborted) return
        // Keep the route identifiers even when the API returns canonical IDs.
        setNavigation(parents.map((parent, index) => ({
          Id: parentIds[index],
          detail: parent,
        })))
      })
      .catch(error => {
        if (!controller.signal.aborted) {
          setNavigation([])
          setNavigationError(error instanceof Error && error.message ? error.message : '恢复媒体导航失败')
        }
      })

    return () => { controller.abort() }
  }, [requestedLibraryId, requestedParentKey, navigationAttempt])

  // Support direct deep links like /media?item=<id>
  useEffect(() => {
    if (!requestedItemId) return
    const controller = new AbortController()
    if (requestedDetailMode) {
      setDetailModal(current => current?.id === requestedItemId
        ? { ...current, tab: requestedDetailTab }
        : { id: requestedItemId, tab: requestedDetailTab })
      return
    }
    api.getItem(requestedItemId, ITEM_FIELDS, controller.signal)
      .then(mediaItem => {
        const latest = route.current.searchParams
        if (controller.signal.aborted || latest.get('item') !== requestedItemId
          || latest.get('library') !== requestedLibraryId || latest.get('detail') === '1'
          || latest.getAll('parent').join('\u001f') !== requestedParentKey) return
        if (isMediaParent(mediaItem)) {
          setSearch('')
          setSearchInput('')
          setNavigation([{ Id: mediaItem.Id, detail: mediaItem }])
          deepLinkParent.current = mediaItem
          const nextParams = withoutNavigationParams(latest)
          nextParams.append('parent', mediaItem.Id)
          route.current.setSearchParams(nextParams, { replace: true })
        } else {
          setDetailModal({ id: mediaItem.Id, item: mediaItem, full: true, tab: requestedDetailTab })
        }
      })
      .catch(error => {
        if (!controller.signal.aborted) toast.exception(error, '加载媒体详情失败')
      })
    return () => { controller.abort() }
  }, [requestedItemId, requestedDetailMode, requestedDetailTab, requestedLibraryId, requestedParentKey, toast])

  useEffect(() => {
    setDetailModal(current => current?.sourceKey && current.sourceKey !== browseViewKey ? null : current)
  }, [browseViewKey, hierarchyRoutePending, navigationError, showLibrarySections])

  function handleSearch(e: FormEvent) {
    e.preventDefault()
    const nextParams = withoutNavigationParams(searchParams)
    setNavigation([])
    setSearch(searchInput)
    setSearchParams(nextParams, { replace: true })
  }

  function openItemDetail(item: BaseItem, tab: DetailTab = 'info') {
    setDetailModal({ sourceKey: browseViewKey, id: item.Id, item, tab })
  }

  function openParent(item: BaseItem, library?: Library) {
    const nextLibrary = library || activeLibrary
    const nextNavigation = [...navigation, { Id: item.Id, detail: item }]
    const nextParams = withoutNavigationParams(searchParams)
    if (nextLibrary) nextParams.set('library', nextLibrary.Id)
    nextNavigation.forEach(parent => nextParams.append('parent', parent.Id))

    setNavigation(nextNavigation)
    mediaScrollContainer()?.scrollTo({ top: 0 })
    setSearchParams(nextParams)
  }

  function goToNavigationIndex(index: number) {
    if (index < 0 && !navigationError && !activeLibrary && entryOrigin === 'home') {
      navigate('/home')
      return
    }

    const nextNavigation = index < 0 ? [] : navigation.slice(0, index + 1)
    const nextParams = withoutNavigationParams(searchParams)
    if (activeLibrary) nextParams.set('library', activeLibrary.Id)
    nextNavigation.forEach(parent => nextParams.append('parent', parent.Id))

    setDetailModal(null)
    setNavigation(nextNavigation)
    setSearchParams(nextParams)
  }

  function navigateToPage(pageNumber: number) {
    const nextParams = new URLSearchParams(searchParams)
    if (pageNumber > 0) nextParams.set('page', String(pageNumber))
    else nextParams.delete('page')
    mediaScrollContainer()?.scrollTo({ top: 0 })
    setSearchParams(nextParams)
  }

  function closeItemDetail() {
    setDetailModal(null)
    if (!requestedItemId) return
    const nextParams = new URLSearchParams(searchParams)
    nextParams.delete('item')
    nextParams.delete('detail')
    nextParams.delete('tab')
    setSearchParams(nextParams, { replace: true })
  }

  return {
    view: {
      browseViewKey, currentParent, activeLibrary, requestedLibraryId, page, showLibrarySections,
      hierarchyRoutePending, navigationError, sortBy: effectiveSortKey, sortOrder, search,
    },
    filters: {
      currentParent, isBoxSetParent, sortBy: effectiveSortKey, setSortBy: isBoxSetParent ? setBoxSetSortBy : setSortBy,
      sortOrder, setSortOrder, search, searchInput, setSearchInput, handleSearch,
      clearSearch: () => { setSearch(''); setSearchInput('') },
    },
    navigation, entryOrigin, openParent, goToNavigationIndex, navigateToPage,
    detailModal: !detailModal?.sourceKey || detailModal.sourceKey === browseViewKey ? detailModal : null,
    openItemDetail, closeItemDetail,
    retryNavigation: () => setNavigationAttempt(attempt => attempt + 1),
  }
}
