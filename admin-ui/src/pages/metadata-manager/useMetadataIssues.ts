import { useCallback, useEffect, useLayoutEffect, useMemo, useRef, useState } from 'react'
import { api, subscribeAdminEvents, type MetadataIssueFilter, type MetadataIssuePage } from '../../api'
import { createSingleFlightPoller } from '../../lib/singleFlightPoller'
import { useLibraries } from '../../lib/useLibraries'
import {
  captureViewCacheToken,
  getCachedView,
  invalidateViewCache,
  setCachedViewIfCurrent,
} from '../../lib/viewCache'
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
  const [awaitingRefresh, setAwaitingRefresh] = useState(false)
  const refreshSubmitSeqRef = useRef(0)
  const loadRequest = useRef(0)
  const listRead = useRef<AbortController | null>(null)
  const pausePollingRef = useRef(pausePolling)
  const dirtyRef = useRef(false)
  const filterKey = JSON.stringify([libraryId, itemType, issueFilter, search, genre, studio, page])
  const activeFilterKeyRef = useRef<string | null>(null)
  const [loadedFilterKey, setLoadedFilterKey] = useState(cachedList ? filterKey : null)
  const rowsCurrent = loadedFilterKey === filterKey

  useLayoutEffect(() => {
    pausePollingRef.current = pausePolling
  }, [pausePolling])

  // Invalidate the previous read before the new filter's debounce starts.
  useLayoutEffect(() => {
    activeFilterKeyRef.current = filterKey
    return () => {
      activeFilterKeyRef.current = null
      loadRequest.current++
      listRead.current?.abort()
    }
  }, [filterKey])

  const load = useCallback(async (options?: { silent?: boolean; rethrow?: boolean }) => {
    const silent = options?.silent === true
    if (activeFilterKeyRef.current !== filterKey) return
    dirtyRef.current = false
    const requestId = ++loadRequest.current
    const submitSeq = refreshSubmitSeqRef.current
    const cacheToken = captureViewCacheToken(METADATA_CACHE_KEY)
    listRead.current?.abort()
    const controller = new AbortController()
    listRead.current = controller
    if (!silent) {
      setLoading(true)
      setError('')
    }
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
        if (page > 0 && !result.Items.length && result.TotalRecordCount > 0) {
          setPage(Math.max(0, Math.ceil(result.TotalRecordCount / PAGE_SIZE) - 1))
          return
        }
        setError('')
        setLoadedFilterKey(filterKey)
        setSelected(current => new Set(selectedRows(result.Items, current).map(item => item.Id)))
        setList(result)
        setHasLoaded(true)
        if (submitSeq === refreshSubmitSeqRef.current && result.PendingQueueCount === 0) {
          setAwaitingRefresh(false)
        }
        if (issueFilter === 'all' && !libraryId && !itemType && !search && !genre && !studio && page === 0) {
          setCachedViewIfCurrent(METADATA_CACHE_KEY, result, cacheToken)
        }
      }
    } catch (err) {
      if (requestId === loadRequest.current) {
        setError(err instanceof Error ? err.message : '读取失败')
        if (options?.rethrow) throw err
      }
    } finally {
      if (requestId === loadRequest.current) setLoading(false)
    }
  }, [libraryId, itemType, issueFilter, search, genre, studio, page, filterKey, setPage])

  const latestLoadRef = useRef(load)
  useLayoutEffect(() => {
    latestLoadRef.current = load
  }, [load])

  const poller = useMemo(
    () => createSingleFlightPoller(
      () => latestLoadRef.current({ silent: true, rethrow: true }),
      15_000,
    ),
    [],
  )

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
    poller.start(false)
    const unsubscribe = subscribeAdminEvents(event => {
      if (
        event.MessageType !== 'MetadataRefreshCompleted' &&
        event.MessageType !== 'LibraryChanged' &&
        event.MessageType !== 'AdminEventsReconnected'
      ) {
        return
      }
      invalidateViewCache(['page:media:', 'page:home', 'page:collections', 'page:metadata:'])
      if (pausePollingRef.current) {
        dirtyRef.current = true
      } else {
        poller.refresh()
      }
    })
    return () => {
      unsubscribe()
      poller.stop()
    }
  }, [poller])

  useEffect(() => {
    if (!pausePolling && dirtyRef.current) {
      dirtyRef.current = false
      poller.refresh()
    }
  }, [pausePolling, poller])

  const shouldPoll = !pausePolling && (awaitingRefresh || (rowsCurrent && !loading && !error && list.PendingQueueCount > 0))
  useEffect(() => {
    poller.setPolling(shouldPoll)
  }, [poller, shouldPoll])

  const notifyRefreshSubmitted = useCallback(() => {
    refreshSubmitSeqRef.current += 1
    setAwaitingRefresh(true)
  }, [])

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
    onRefreshSubmitted: notifyRefreshSubmitted,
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
