import { useCallback, useEffect, useLayoutEffect, useRef, useState } from 'react'
import { api, subscribeAdminEvents, type BaseItem, type RemoteSearchResult } from '../../api'
import { identificationReview, metadataRefreshResult } from '../../lib/identification'
import { useFeedback } from '../Feedback'
import { identificationConfirmation } from './IdentificationReview'
import { matchesSearchProvider } from './searchProviders'

interface IdentificationOptions {
  item: BaseItem | null
  itemId: string
  isAdmin: boolean
  active: boolean
  detailLoading: boolean
  initialItemComplete: boolean
  captureDetail: () => () => boolean
  notifyRefresh: () => void
  onRefresh?: () => void
  scrollToTop: () => void
}

export type ItemIdentification = ReturnType<typeof useItemIdentification>

export function useItemIdentification({
  item, itemId, isAdmin, active, detailLoading, initialItemComplete,
  captureDetail, notifyRefresh, onRefresh, scrollToTop,
}: IdentificationOptions) {
  const { confirm } = useFeedback()
  const [scraping, setScraping] = useState(false)
  const [reviewing, setReviewing] = useState(false)
  const [scrapeMsg, setScrapeMsg] = useState('')
  const [scrapeError, setScrapeError] = useState('')
  const [searchResults, setSearchResults] = useState<RemoteSearchResult[]>([])
  const [searchPage, setSearchPage] = useState(0)
  const searchSeqRef = useRef(0)
  const searchRead = useRef<AbortController | null>(null)
  const seriesLookup = useRef<string | null>(null)
  const searchEdited = useRef(false)
  const [searching, setSearching] = useState(false)
  const [searchProvider, setSearchProvider] = useState('')
  const [searchName, setSearchName] = useState('')
  const [searchYear, setSearchYear] = useState('')
  const [manualIds, setManualIds] = useState<Record<string, string>>({})
  const [recursiveRefresh, setRecursiveRefresh] = useState(false)
  const mounted = useRef(true)
  const finishRefresh = useRef<((result: ReturnType<typeof metadataRefreshResult>) => void) | null>(null)
  const canProbeMedia = isAdmin && !!item && (item.Type === 'Movie' || item.Type === 'Episode') && Boolean(item.Path)
  const canRefreshChildren = !!item && (item.Type === 'Series' || item.Type === 'Season')
  const canIdentify = !!item && ['Movie', 'Series', 'Season', 'Episode'].includes(item.Type)

  useLayoutEffect(() => {
    mounted.current = true
    return () => {
      mounted.current = false
      searchSeqRef.current++
      searchRead.current?.abort()
      finishRefresh.current?.(null)
    }
  }, [itemId])

  const resetSearch = useCallback(() => {
    searchSeqRef.current++
    searchRead.current?.abort()
    setSearching(false)
    setSearchResults([])
  }, [])

  useEffect(() => {
    setScrapeMsg('')
    setScrapeError('')
    setSearchProvider('')
    setManualIds({})
    resetSearch()
    seriesLookup.current = null
    searchEdited.current = false
  }, [itemId, initialItemComplete, resetSearch])

  useEffect(() => {
    if (!item) return
    const initialIdentifyName = (item.Type === 'Episode' || item.Type === 'Season')
      ? (item.SeriesName || item.Name)
      : item.Name
    if (!searchEdited.current) {
      setSearchName(initialIdentifyName)
      setSearchYear(item.ProductionYear?.toString() || '')
      resetSearch()
    }
    setRecursiveRefresh(item.Type === 'Series' || item.Type === 'Season')
  }, [resetSearch, item?.Id, item?.Name, item?.ProductionYear, item?.Type, item?.SeriesId, item?.SeriesName])

  useEffect(() => {
    if (!isAdmin || !active || detailLoading || item?.Id !== itemId) return
    if (item.Type !== 'Episode' && item.Type !== 'Season') return
    if (searchEdited.current || !item.SeriesId || seriesLookup.current === item.SeriesId) return
    seriesLookup.current = item.SeriesId
    const seq = searchSeqRef.current
    void api.getItem(item.SeriesId, 'ProductionYear').then(series => {
      if (!mounted.current || seq !== searchSeqRef.current) return
      if (series.Name) setSearchName(series.Name)
      if (series.ProductionYear) setSearchYear(String(series.ProductionYear))
    }).catch(() => undefined)
  }, [isAdmin, active, detailLoading, itemId, item?.Id, item?.Type, item?.SeriesId])

  async function runAndWaitForRefresh(trigger: () => Promise<void>, mode: 'identify' | 'refresh') {
    if (!item) return
    // Subscribe first so a fast completion can arrive before the HTTP response.
    // Applying IDs changes the item before scraping starts, so a changed row
    // cannot establish the outcome of the background job.
    const completion = new Promise<ReturnType<typeof metadataRefreshResult>>(resolve => {
      finishRefresh.current = resolve
    })
    const unsubscribe = subscribeAdminEvents(event => {
      const result = metadataRefreshResult(event)
      if (result?.id === item.Id) finishRefresh.current?.(result)
    })
    let timer: number | undefined
    try {
      await trigger()
      if (!mounted.current) return onRefresh?.()
      if (mode === 'identify') setManualIds({})
      const submitted = mode === 'identify' ? '识别请求已提交' : '刷新请求已提交'
      setScrapeMsg(`${submitted}，正在等待后台刮削结果。`)
      timer = window.setTimeout(() => finishRefresh.current?.(null), 20_000)
      const result = await completion
      if (!mounted.current) return onRefresh?.()
      if (result?.status === 'Failed') {
        setScrapeMsg('')
        setScrapeError(`${submitted}，后台刮削失败。${result.error || '请检查服务器日志。'}`)
      } else {
        setScrapeMsg(result ? '后台刮削完成' : `${submitted}，尚未收到后台刮削结果，请稍后查看。`)
      }
      notifyRefresh()
    } finally {
      window.clearTimeout(timer)
      finishRefresh.current = null
      unsubscribe()
    }
  }

  async function runScrape(trigger: () => Promise<void>, mode: 'refresh' | 'probe' | 'identify' = 'refresh') {
    setScraping(true)
    setScrapeMsg(mode === 'probe' ? '探测中，请稍候...' : '正在提交请求…')
    setScrapeError('')
    try {
      if (mode === 'probe') {
        await trigger()
        if (!mounted.current) return
        setScrapeMsg('媒体探测完成')
        notifyRefresh()
      } else {
        await runAndWaitForRefresh(trigger, mode)
      }
    } catch (e: unknown) {
      setScrapeMsg('')
      setScrapeError(e instanceof Error ? e.message : String(e))
    } finally {
      setScraping(false)
    }
  }

  async function handleScrape(replaceAll = false) {
    if (!item) return
    await runScrape(() => api.refreshItemMetadata(item.Id, replaceAll, canRefreshChildren && recursiveRefresh))
  }

  function editSearch() {
    searchEdited.current = true
    resetSearch()
  }

  async function handleSearch() {
    if (!item || searching || !searchName.trim()) return
    searchEdited.current = true
    const seq = ++searchSeqRef.current
    const controller = new AbortController()
    searchRead.current = controller
    setSearchPage(0)
    setSearchResults([])
    setSearching(true)
    setScrapeError('')
    try {
      const type = ['Series', 'Season', 'Episode'].includes(item.Type) ? 'Series' : 'Movie'
      const year = searchYear ? parseInt(searchYear) : undefined
      const results = await api.searchRemote(
        type,
        searchName,
        year,
        item.Id,
        searchProvider || undefined,
        controller.signal,
      )
      if (!mounted.current || seq !== searchSeqRef.current) return
      setSearchResults(results)
      const matched = searchProvider
        ? results.filter(result => matchesSearchProvider(result, searchProvider))
        : results
      if (matched.length === 0) {
        setScrapeError(
          searchProvider === 'Bangumi'
            ? '未找到 Bangumi 匹配结果。请修改搜索词、年份后重试。'
            : '未找到匹配结果。请修改搜索词、年份后重试。',
        )
      }
    } catch (e) {
      if (!mounted.current || seq !== searchSeqRef.current) return
      setScrapeError(e instanceof Error ? e.message : '搜索失败')
    } finally {
      if (mounted.current && seq === searchSeqRef.current) setSearching(false)
    }
  }

  async function handleApply(candidate?: RemoteSearchResult) {
    if (!item || !canIdentify || item.Id !== itemId || scraping || reviewing) return
    const detailCurrent = captureDetail()
    setReviewing(true)
    setScrapeError('')
    setScrapeMsg('')
    try {
      const preview = await api.getIdentificationPreview(item.Id)
      if (!detailCurrent()) return
      const review = identificationReview(item, preview, candidate ? { candidate } : { manualIds })
      const accepted = await confirm(identificationConfirmation(review))
      if (!accepted || review.locked || !detailCurrent()) return
      await runScrape(() => api.applySearchResult(item.Id, review.providerIds, review.searchResultType), 'identify')
    } catch (error) {
      if (detailCurrent()) {
        setScrapeError(error instanceof Error ? error.message : '读取识别预览失败')
        scrollToTop()
      }
    } finally {
      setReviewing(false)
    }
  }

  async function handleMediaProbe() {
    if (!item || !canProbeMedia) return
    await runScrape(() => api.probeItemMediaInfo(item.Id), 'probe')
  }

  const visibleSearchResults = searchProvider
    ? searchResults.filter(result => matchesSearchProvider(result, searchProvider))
    : searchResults

  function changeProvider(value: string) {
    setSearchPage(0)
    setSearchProvider(value)
    setScrapeError('')
  }

  return {
    canProbeMedia, handleMediaProbe, canRefreshChildren, recursiveRefresh, setRecursiveRefresh,
    scraping, reviewing, scrapeMsg, scrapeError, handleScrape, canIdentify, handleApply,
    manualIds, setManualIds, searchProvider, changeProvider, searching, handleSearch,
    searchName, setSearchName, searchYear, setSearchYear, editSearch,
    searchPage, setSearchPage, visibleSearchResults, hasResults: searchResults.length > 0,
  }
}
