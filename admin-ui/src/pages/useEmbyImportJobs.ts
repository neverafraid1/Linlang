import { useCallback, useEffect, useMemo, useRef, useState } from 'react'
import { api, subscribeAdminEvents, type EmbyImportJob } from '../api'
import { useFeedback } from '../components/Feedback'
import { createSingleFlightPoller } from '../lib/singleFlightPoller'
import { getCachedView, invalidateMigrationCaches, setCachedView } from '../lib/viewCache'
import {
  appendMigrationHistory, finishedMigrationJobs, isLibraryMigrationJob, isMigrationJobActive,
  isMigrationJobFinished, mergeMigrationFirstPage, migrationCursor, migrationHistory, MIGRATION_PAGE_SIZE,
  removeMigrationJob, updateMigrationJob, type MigrationHistory,
} from './embyMigrationLogic'

const JOBS_CACHE_KEY = 'page:libraries:jobs'

export function useEmbyImportJobs(onLibraryFinished?: () => void) {
  const feedback = useFeedback()
  const [history, setHistory] = useState(() => migrationHistory(getCachedView<EmbyImportJob[]>(JOBS_CACHE_KEY)))
  const latest = useRef(history)
  const [activeJobId, setActiveJobId] = useState<string | null>(null)
  const [cancellingJobIds, setCancellingJobIds] = useState(new Set<string>())
  const [loadingJobs, setLoadingJobs] = useState(true)
  const [jobsError, setJobsError] = useState('')
  const [loadingMoreHistory, setLoadingMoreHistory] = useState(false)
  const [historyError, setHistoryError] = useState('')
  const firstRead = useRef<{ history: MigrationHistory } | null>(null)
  const olderRead = useRef<{ cursor: string } | null>(null)
  const mounted = useRef(false)

  const publish = useCallback((next: MigrationHistory) => {
    const finished = finishedMigrationJobs(latest.current.jobs, next.jobs)
    latest.current = next
    setHistory(next)
    if (finished.length) {
      invalidateMigrationCaches()
      if (finished.some(isLibraryMigrationJob)) onLibraryFinished?.()
    }
    // Only the live first page is shared across views. Historical traversal stays local.
    setCachedView(
      JOBS_CACHE_KEY,
      next.jobs.length <= MIGRATION_PAGE_SIZE ? next.jobs : next.jobs.slice(0, MIGRATION_PAGE_SIZE),
    )
    setActiveJobId(previous => previous && next.jobs.some(job => job.Id === previous)
      ? previous : next.jobs.find(isMigrationJobActive)?.Id ?? null)
    setCancellingJobIds(previous => {
      if (!previous.size) return previous
      const activeCancelling = new Set<string>()
      for (const job of next.jobs) {
        if (previous.has(job.Id) && isMigrationJobActive(job)) activeCancelling.add(job.Id)
      }
      return activeCancelling.size === previous.size ? previous : activeCancelling
    })
  }, [onLibraryFinished])

  const readJobs = useCallback(async (manual: boolean) => {
    const request = { history: latest.current }
    firstRead.current = request
    if (manual) setLoadingJobs(true)
    try {
      const page = await api.getEmbyImportJobs({ limit: MIGRATION_PAGE_SIZE })
      if (firstRead.current !== request) return
      const next = mergeMigrationFirstPage(latest.current, page, MIGRATION_PAGE_SIZE, request.history)
      if (migrationCursor(next) !== migrationCursor(latest.current)) setHistoryError('')
      publish(next)
      setJobsError('')
    } catch (error) {
      if (firstRead.current !== request) return
      setJobsError(error instanceof Error ? error.message : '读取迁移任务失败')
      throw error
    } finally {
      if (firstRead.current === request) {
        firstRead.current = null
        setLoadingJobs(false)
      }
    }
  }, [publish])

  const poller = useMemo(() => createSingleFlightPoller(readJobs), [readJobs])
  const syncJobs = poller.refresh
  const hasRunningJob = history.jobs.some(isMigrationJobActive)

  useEffect(() => {
    mounted.current = true
    poller.start()
    const unsubscribe = subscribeAdminEvents(event => {
      if (event.MessageType === 'AdminEventsReconnected') {
        syncJobs()
        return
      }
      if (event.MessageType !== 'EmbyMigrationProgress' || !event.Data) return
      const data = event.Data
      const id = data.JobId
      if (typeof id !== 'string' || !id) return
      const known = latest.current.jobs.find(job => job.Id === id)
      if (known) publish(updateMigrationJob(latest.current, id, data))
      const terminal = data.Done === true || latest.current.jobs.some(job => job.Id === id && isMigrationJobFinished(job))
      if (terminal && !known) {
        invalidateMigrationCaches()
        onLibraryFinished?.()
      }
      if (terminal || !known) syncJobs()
    })
    return () => {
      mounted.current = false
      firstRead.current = null
      olderRead.current = null
      unsubscribe()
      poller.stop()
    }
  }, [onLibraryFinished, poller, publish, syncJobs])

  useEffect(() => {
    poller.setPolling(hasRunningJob)
  }, [hasRunningJob, poller])

  async function loadMoreHistory() {
    const cursor = migrationCursor(latest.current)
    if (!cursor || olderRead.current) return
    const request = { cursor }
    olderRead.current = request
    setLoadingMoreHistory(true)
    setHistoryError('')
    try {
      const page = await api.getEmbyImportJobs({ limit: MIGRATION_PAGE_SIZE, cursor })
      if (olderRead.current !== request || migrationCursor(latest.current) !== cursor) return
      publish(appendMigrationHistory(latest.current, page))
    } catch (error) {
      if (olderRead.current === request && migrationCursor(latest.current) === cursor) {
        setHistoryError(error instanceof Error ? error.message : '读取历史迁移任务失败')
      }
    } finally {
      if (olderRead.current === request) {
        olderRead.current = null
        setLoadingMoreHistory(false)
      }
    }
  }

  const trackSubmittedJob = useCallback((job: EmbyImportJob) => {
    if (!mounted.current) return
    firstRead.current = null
    const current = latest.current
    if (!current.jobs.some(entry => entry.Id === job.Id)) publish({ ...current, jobs: [job, ...current.jobs] })
    setActiveJobId(job.Id)
    syncJobs(true)
  }, [publish, syncJobs])

  async function handleCancelJob(job: EmbyImportJob) {
    const ok = await feedback.confirm({
      title: '停止迁移任务',
      description: '确定要停止当前正在运行的迁移任务吗？已导入的数据会保留，未完成的部分可稍后重新发起迁移。',
      confirmLabel: '停止任务',
      danger: true,
    })
    if (!ok || !mounted.current) return
    const target = latest.current.jobs.find(entry => entry.Id === job.Id)
    if (!target || !isMigrationJobActive(target)) return
    setCancellingJobIds(current => new Set(current).add(job.Id))
    try {
      const accepted = await api.cancelEmbyImportJob(job.Id)
      if (!mounted.current) return
      if (accepted.State === 'Cancelled') {
        publish(updateMigrationJob(latest.current, job.Id, { State: 'Cancelled', Phase: 'cancelled' }))
      }
      feedback.toast.success('已请求停止迁移任务')
      syncJobs(true)
    } catch (error) {
      setCancellingJobIds(current => {
        const next = new Set(current)
        next.delete(job.Id)
        return next
      })
      feedback.toast.exception(error, '停止迁移任务失败')
    }
  }

  async function handleDeleteJob(job: EmbyImportJob) {
    const ok = await feedback.confirm({
      title: '删除迁移任务记录',
      description: '确定删除这条已结束的迁移任务记录吗？不会影响已导入的数据。',
      confirmLabel: '删除',
      danger: true,
    })
    if (!ok || !mounted.current) return
    const target = latest.current.jobs.find(entry => entry.Id === job.Id)
    if (!target || !isMigrationJobFinished(target)) return
    try {
      await api.deleteEmbyImportJob(job.Id)
      if (!mounted.current) return
      // Neither in-flight list may reinsert the deleted record or keep its cursor.
      firstRead.current = null
      olderRead.current = null
      setLoadingMoreHistory(false)
      setHistoryError('')
      publish(removeMigrationJob(latest.current, job.Id))
      syncJobs(true)
      feedback.toast.success('任务记录已删除')
    } catch (error) {
      feedback.toast.exception(error, '删除任务记录失败')
    }
  }

  return {
    jobs: history.jobs, activeJobId, setActiveJobId, hasRunningJob, cancellingJobIds,
    loadingJobs, jobsError, syncJobs, trackSubmittedJob, handleCancelJob, handleDeleteJob,
    loadMoreHistory, hasMoreHistory: history.hasMoreHistory, loadingMoreHistory, historyError,
  }
}
