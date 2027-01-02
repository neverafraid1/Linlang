import { useCallback, useEffect, useLayoutEffect, useMemo, useRef, useState } from 'react'
import { api, type MetadataIssueFilter, type MetadataIssuePage } from '../../api'
import { useLibraries } from '../../lib/useLibraries'
import { getCachedView, setCachedView } from '../../lib/viewCache'
import { selectedRows } from '../metadataSelection'
import { useMetadataBatch } from './useMetadataBatch'

const METADATA_CACHE_KEY = 'page:metadata:default'
const PAGE_SIZE = 100

interface IssueFilters {
  libraryId: string
  itemType: string
  search: string
  genre: string
  studio: string
  issueFilter: MetadataIssueFilter
}

export type MetadataIssues = ReturnType<typeof useMetadataIssues>

export function useMetadataIssues(pausePolling: boolean) {
  const cachedList = getCachedView<MetadataIssuePage>(METADATA_CACHE_KEY)
  const { items: libraries, error: libraryError } = useLibraries()
  const [filters, setFilters] = useState<IssueFilters>({
    libraryId: '', itemType: '', search: '', genre: '', studio: '', issueFilter: 'all',
  })
  const { libraryId, itemType, search, genre, studio, issueFilter } = filters
  const [list, setList] = useState<MetadataIssuePage>(() => cachedList ?? {
    Items: [], TotalRecordCount: 0, PendingQueueCount: 0, FailedCount: 0, NoMatchCount: 0,
  })
  const { Items: items, TotalRecordCount: total } = list
  const [page, setPageState] = useState(0)
  const [selected, setSelected] = useState<Set<string>>(new Set())

  const clearSelection = useCallback(() => {
    setSelected(current => (current.size > 0 ? new Set() : current))
  }, [])

  const setPage = useCallback((nextPage: number) => {
    setPageState(nextPage)
    clearSelection()
  }, [clearSelection])
  const [loading, setLoading] = useState(!cachedList)
  const [hasLoaded, setHasLoaded] = useState(Boolean(cachedList))
  const [error, setError] = useState('')
  const loadRequest = useRef(0)
  const listRead = useRef<AbortController | null>(null)
  const filterKey = JSON.stringify([libraryId, itemType, issueFilter, search, genre, studio, page])
  const activeFilterKeyRef = useRef<string | null>(null)
  const [loadedFilterKey, setLoadedFilterKey] = useState(cachedList ? filterKey : null)
  const rowsCurrent = loadedFilterKey === filterKey

  // Invalidate the previous read before the new filter's debounce starts.
  useLayoutEffect(() => {
    activeFilterKeyRef.current = filterKey
    return () => {
      activeFilterKeyRef.current = null
      loadRequest.current++
      listRead.current?.abort()
    }
  }, [filterKey])

  const load = useCallback(async () => {
    if (activeFilterKeyRef.current !== filterKey) return
    const requestId = ++loadRequest.current
    listRead.current?.abort()
    const controller = new AbortController()
    listRead.current = controller
    setLoading(true)
    setError('')
    try {
      const result = await api.getMetadataIssues({
        LibraryId: libraryId || undefined,
        ItemType: itemType || undefined,
        IssueFilter: issueFilter,
        SearchTerm: search || undefined,
        Genres: genre || undefined,
        Studios: studio || undefined,
        StartIndex: page * PAGE_SIZE,
        Limit: PAGE_SIZE,
      }, controller.signal)
      if (requestId === loadRequest.current) {
        if (page > 0 && !result.Items.length) {
          setPage(Math.max(0, Math.ceil(result.TotalRecordCount / PAGE_SIZE) - 1))
          return
        }
        setLoadedFilterKey(filterKey)
        setSelected(current => new Set(selectedRows(result.Items, current).map(item => item.Id)))
        setList(result)
        setHasLoaded(true)
        if (issueFilter === 'all' && !libraryId && !itemType && !search && !genre && !studio && page === 0) {
          setCachedView(METADATA_CACHE_KEY, result)
        }
      }
    } catch (err) {
      if (requestId === loadRequest.current) setError(err instanceof Error ? err.message : '读取失败')
    } finally {
      if (requestId === loadRequest.current) setLoading(false)
    }
  }, [libraryId, itemType, issueFilter, search, genre, studio, page, filterKey, setPage])

  function updateFilter(change: Partial<IssueFilters>) {
    setFilters(current => ({ ...current, ...change }))
    setPage(0)
  }

  useEffect(() => {
    const delay = search || genre || studio ? 180 : 0
    if (delay === 0) {
      void load()
      return
    }
    const timer = window.setTimeout(() => { void load() }, delay)
    return () => window.clearTimeout(timer)
  }, [load, search, genre, studio])

  useEffect(() => {
    if (!rowsCurrent || loading || error || !list.PendingQueueCount || pausePolling) return
    const tick = () => {
      if (typeof document !== 'undefined' && document.visibilityState === 'hidden') return
      void load()
    }
    const timer = window.setInterval(tick, 15_000)
    const onVisibilityChange = () => {
      if (typeof document !== 'undefined' && document.visibilityState === 'visible') {
        void load()
      }
    }
    if (typeof document !== 'undefined') {
      document.addEventListener('visibilitychange', onVisibilityChange)
    }
    return () => {
      window.clearInterval(timer)
      if (typeof document !== 'undefined') {
        document.removeEventListener('visibilitychange', onVisibilityChange)
      }
    }
  }, [list, rowsCurrent, loading, error, pausePolling, load])

  const selectedItems = useMemo(
    () => rowsCurrent ? selectedRows(items, selected) : [],
    [rowsCurrent, items, selected],
  )

  function toggle(id: string) {
    setSelected(current => {
      const next = new Set(current)
      if (next.has(id)) next.delete(id)
      else next.add(id)
      return next
    })
  }

  function toggleAll(checked: boolean) {
    setSelected(checked ? new Set(items.map(item => item.Id)) : new Set())
  }

  const batch = useMetadataBatch({
    libraryId, libraryName: libraries.find(l => l.Id === libraryId)?.Name, list,
    filterKey, activeFilterKeyRef, selectedItems, clearSelection, load,
  })

  return {
    filters: { ...filters, libraries, updateFilter },
    summary: { list, issueFilter, rowsCurrent, loading, load, busy: batch.busy, retryIssues: batch.retryIssues },
    table: { items, selected, selectedCount: selectedItems.length, toggle, toggleAll, rowsCurrent, loading, hasLoaded },
    batchBar: batch.bar,
    bulkResult: batch.bulkResult,
    busy: batch.busy,
    libraryError, error, loading, load, page, setPage, total, totalPages: Math.ceil(total / PAGE_SIZE),
  }
}
