import { useLayoutEffect, useRef, useState, type RefObject } from 'react'
import { api, captureSession, type MetadataIssueItem, type MetadataIssuePage } from '../../api'
import { useFeedback } from '../../components/Feedback'
import { mapSettledWithConcurrency } from '../../concurrency'
import { ApiError, transient } from '../../lib/httpError'
import { invalidateViewCache } from '../../lib/viewCache'

type BatchFailure = { row: MetadataIssueItem; outcome: 'permanent' | 'retryable' | 'unknown' }

interface MetadataBatchOptions {
  libraryId: string
  libraryName?: string
  list: MetadataIssuePage
  filterKey: string
  activeFilterKeyRef: RefObject<string | null>
  selectedItems: MetadataIssueItem[]
  clearSelection: () => void
  load: (options?: { silent?: boolean }) => Promise<void>
  onRefreshSubmitted: () => void
}

export function useMetadataBatch({
  libraryId, libraryName, list, filterKey, activeFilterKeyRef, selectedItems, clearSelection, load, onRefreshSubmitted,
}: MetadataBatchOptions) {
  const { toast, prompt, confirm } = useFeedback()
  const [busy, setBusy] = useState('')
  const [bulkResult, setBulkResult] = useState<{ message: string; retry?: () => void } | null>(null)
  const refreshable = selectedItems.filter(item => item.ScrapeStatus !== 'needs_confirmation')
  const skipped = selectedItems.length - refreshable.length

  // Batch ownership is independent of the currently displayed query.
  const latestLoad = useRef(load)
  useLayoutEffect(() => { latestLoad.current = load }, [load])

  async function retryIssues(filter: 'failed' | 'no_match') {
    const scope = libraryName || '全部媒体库'
    const label = filter === 'failed' ? '刮削失败' : '无结果'
    const count = filter === 'failed' ? list.FailedCount : list.NoMatchCount
    const accepted = await confirm({
      title: '重新刮削',
      description: `将重试「${scope}」中全部 ${count} 个${label}的项目，不受当前搜索条件限制。已锁定的项目将跳过。`,
      confirmLabel: '重试',
    })
    if (!accepted || activeFilterKeyRef.current !== filterKey) return
    setBusy('retry')
    try {
      const result = await api.retryFailedMetadata({ LibraryId: libraryId || undefined, IssueFilter: filter })
      toast.success(`已提交 ${result.EnqueuedCount} 项重试`)
      invalidateViewCache(['page:metadata:'])
      if (result.EnqueuedCount > 0) {
        onRefreshSubmitted()
        void latestLoad.current({ silent: true })
      }
    } catch (err) {
      toast.exception(err, '提交重试失败')
    } finally {
      setBusy('')
    }
  }

  async function runBatch(
    rows: MetadataIssueItem[],
    kind: 'refresh' | 'lock',
    action: (item: MetadataIssueItem) => Promise<unknown>,
    previous?: Map<string, BatchFailure>,
    sameSession = captureSession(),
  ) {
    if (!rows.length || !activeFilterKeyRef.current) return
    setBusy(kind)
    if (!previous) setBulkResult(null)
    try {
      const results = await mapSettledWithConcurrency(rows, kind === 'refresh' ? 4 : 8, action, sameSession)
      if (!sameSession()) {
        clearSelection()
        setBulkResult({ message: '登录身份已变更，已停止批量操作。请核对已提交的项目。' })
        return
      }
      const unresolved = new Map(previous)
      let count = 0
      let reconcile = false
      results.forEach((result, index) => {
        const row = rows[index]
        if (result.status === 'fulfilled') {
          count++
          unresolved.delete(row.Id)
          return
        }
        const { reason } = result
        // A lost response cannot tell us whether the server committed the write.
        if (reason instanceof ApiError && reason.status < 500 && reason.status !== 408) {
          unresolved.set(row.Id, { row, outcome: transient(reason) ? 'retryable' : 'permanent' })
        } else {
          reconcile = true
          unresolved.set(row.Id, { row, outcome: 'unknown' })
        }
      })
      if (count || reconcile) {
        invalidateViewCache(['page:media:', 'page:home', 'page:collections', 'page:metadata:'])
        if (kind === 'refresh') {
          // Background refresh jobs complete asynchronously; wait for WS events or poller reconciliation
          // instead of immediately reading and re-caching pre-scrape rows.
          onRefreshSubmitted()
        } else if (activeFilterKeyRef.current) {
          void latestLoad.current()
        }
      }
      if (!activeFilterKeyRef.current) return
      if (!previous && activeFilterKeyRef.current === filterKey) clearSelection()
      const summary = kind === 'refresh' ? `已提交 ${count} 项刷新请求` : `已更新 ${count} 项锁定状态`
      if (!unresolved.size) {
        setBulkResult(null)
        toast.info(summary)
        return
      }
      const failures = [...unresolved.values()]
      const failed = failures.filter(item => item.outcome !== 'unknown').map(item => item.row.Id)
      const unknown = failures.filter(item => item.outcome === 'unknown').map(item => item.row.Id)
      const retry = failures.filter(item => item.outcome === 'retryable').map(item => item.row)
      setBulkResult({
        message: [summary, failed.length && '失败编号：' + failed.join('、'),
          unknown.length && '结果未确认，请核对：' + unknown.join('、')].filter(Boolean).join('。'),
        retry: retry.length ? () => void runBatch(retry, kind, action, unresolved, sameSession) : undefined,
      })
    } finally {
      if (activeFilterKeyRef.current !== null) setBusy('')
    }
  }

  function bulkRefresh(replaceAll: boolean) {
    return runBatch(refreshable, 'refresh', item =>
      api.refreshItemMetadata(item.Id, replaceAll, item.Type === 'Series' || item.Type === 'Season'))
  }

  function bulkLock(locked: boolean) {
    return runBatch(selectedItems, 'lock', item =>
      api.updateItemMetadata(item.Id, { LockData: locked, ...(locked ? {} : { LockedFields: [] }) }))
  }

  async function makeCollection() {
    if (!selectedItems.length) return
    const name = await prompt({
      title: '创建合集',
      label: '合集名称',
      confirmLabel: '创建',
    })
    if (!name || activeFilterKeyRef.current !== filterKey) return
    setBusy('collection')
    try {
      await api.createCollection(name, selectedItems.map(item => item.Id))
      invalidateViewCache(['page:collections', 'page:media:'])
      toast.success('合集已创建')
      if (activeFilterKeyRef.current === filterKey) clearSelection()
    } catch (err) {
      toast.exception(err, '创建失败')
    } finally {
      setBusy('')
    }
  }

  return {
    busy, bulkResult, retryIssues,
    bar: {
      busy, selectedCount: selectedItems.length, skipped, canRefresh: refreshable.length > 0,
      bulkRefresh, bulkLock, makeCollection, clearSelection,
    },
  }
}
