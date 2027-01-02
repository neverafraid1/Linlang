import { useEffect, useMemo, useRef, useState, useCallback } from 'react'
import { ArrowDownToLine, RefreshCw } from 'lucide-react'
import { api, logSocketUrl, type LogFile } from '../api'
import { Button } from '../components/ui/button'
import { Badge, PageHeader } from '../components/ui/primitives'
import { Select } from '../components/ui/select'
import { Switch } from '../components/ui/switch'
import { watchSocket, type SocketStatus } from '../lib/socket'
import { retryDelay, transient } from '../lib/httpError'
import { formatBytes } from '../lib/format'
import { cn } from '../lib/utils'
import {
  fetchLogTail,
  isActiveLogFile,
  logSelection,
  parseLogStreamMessage,
  resolveTrailingLogSyncDelay,
  utcDay,
} from './logsLogic'

type LogLevel = 'ERROR' | 'WARN' | 'INFO' | 'DEBUG' | 'TRACE'

const LOG_LEVEL_OPTIONS: Array<{ value: '' | LogLevel; label: string }> = [
  { value: '', label: '全部级别' },
  { value: 'ERROR', label: 'ERROR' },
  { value: 'WARN', label: 'WARN' },
  { value: 'INFO', label: 'INFO' },
  { value: 'DEBUG', label: 'DEBUG' },
  { value: 'TRACE', label: 'TRACE' },
]

const EMPTY_LINES: string[] = []

const LEVEL_TONE_CLASS: Record<LogLevel, string> = {
  ERROR: 'text-danger',
  WARN: 'text-warning',
  INFO: 'text-ink',
  DEBUG: 'text-ink-muted',
  TRACE: 'text-ink-faint',
}

interface ParsedLogLine {
  text: string
  level: LogLevel | undefined
  className: string
}

interface LogSnapshot {
  log: string
  lines: string[]
  total: number
}

function logLevel(line: string): LogLevel | undefined {
  if (/\bERROR\b|\bFATAL\b/i.test(line)) return 'ERROR'
  if (/\bWARN\b|\bWARNING\b/i.test(line)) return 'WARN'
  if (/\bDEBUG\b/i.test(line)) return 'DEBUG'
  if (/\bTRACE\b/i.test(line)) return 'TRACE'
  if (/\bINFO\b/i.test(line)) return 'INFO'
  return undefined
}

export default function LogsPage() {
  const [logFiles, setLogFiles] = useState<LogFile[]>([])
  const [selectedLog, setSelectedLog] = useState('')
  const selectedLogRef = useRef('')
  const [day, setDay] = useState(() => utcDay())
  const serverOffset = useRef(0)
  const [listError, setListError] = useState('')
  const [streamError, setStreamError] = useState('')
  const [retry, setRetry] = useState(0)
  const listRequest = useRef<AbortController | null>(null)
  const [snapshot, setSnapshot] = useState<LogSnapshot>({ log: '', lines: EMPTY_LINES, total: 0 })
  const [loading, setLoading] = useState(true)
  const [error, setError] = useState('')
  const [liveStream, setLiveStream] = useState(true)
  const [followBottom, setFollowBottom] = useState(true)
  const [streamState, setStreamState] = useState<SocketStatus>('paused')
  const [levelFilter, setLevelFilter] = useState<'' | LogLevel>('')
  const [lineCount, setLineCount] = useState(500)
  const containerRef = useRef<HTMLDivElement>(null)
  const followBottomRef = useRef(followBottom)
  followBottomRef.current = followBottom
  const active = !!selectedLog && isActiveLogFile(selectedLog, day)
  const lines = snapshot.log === selectedLog ? snapshot.lines : EMPTY_LINES
  const totalLines = snapshot.log === selectedLog ? snapshot.total : 0

  const selectLog = useCallback((name: string) => {
    if (selectedLogRef.current === name) return
    selectedLogRef.current = name
    setSelectedLog(name)
    setSnapshot({ log: name, lines: EMPTY_LINES, total: 0 })
    setError('')
    setLoading(Boolean(name))
  }, [])

  const pinnedLog = useRef<string | null>(null)
  const directoryTimer = useRef<number | undefined>(undefined)
  const refreshList = useCallback(async function readDirectory(attempt = 0) {
    window.clearTimeout(directoryTimer.current)
    listRequest.current?.abort()
    if (document.hidden) return
    const controller = new AbortController()
    listRequest.current = controller
    let recheck: number | undefined
    try {
      const { Items: files, serverTime } = await api.getLogs(controller.signal)
      if (controller.signal.aborted) return
      if (serverTime !== undefined) serverOffset.current = serverTime - Date.now()
      const today = utcDay(Date.now() + serverOffset.current)
      const selection = logSelection(files, today, pinnedLog.current)
      if (selection.name !== pinnedLog.current) pinnedLog.current = null
      setDay(today)
      setListError('')
      setLogFiles(files)
      selectLog(selection.name)
      if (!files.length) setLoading(false)
      // The first write to today's file may lag UTC midnight.
      if (selection.waiting && attempt < 6) recheck = 2000 * 2 ** attempt
    } catch (reason) {
      if (controller.signal.aborted) return
      setDay(utcDay(Date.now() + serverOffset.current))
      setListError(reason instanceof Error ? reason.message : '日志列表加载失败')
      setLoading(false)
      if (transient(reason) && attempt < 4) recheck = retryDelay(attempt, reason)
    }
    const now = Date.now() + serverOffset.current
    const midnight = 86_400_000 - now % 86_400_000
    const retrySoon = recheck !== undefined && recheck < midnight
    directoryTimer.current = window.setTimeout(
      () => void readDirectory(retrySoon ? attempt + 1 : 0), retrySoon ? recheck : midnight,
    )
  }, [selectLog])

  useEffect(() => {
    const update = () => void refreshList()
    update()
    document.addEventListener('visibilitychange', update)
    return () => {
      window.clearTimeout(directoryTimer.current)
      listRequest.current?.abort()
      document.removeEventListener('visibilitychange', update)
    }
  }, [refreshList])

  useEffect(() => {
    setStreamError('')
    if (!selectedLog) return
    const controller = new AbortController()
    const { signal } = controller
    let running = false
    let pending = false
    let missedWhileHidden = false
    let stopped = false
    let failures = 0
    let lastBroadcastAt = 0
    let recheckedBroadcastAt = 0
    let timer: number | undefined

    // One trailing read regardless of burst size or lag notices. Never
    // concatenate broadcast text with disk lines or count notices as data.
    function schedule(delay: number) {
      if (stopped || signal.aborted) return
      if (document.hidden) {
        missedWhileHidden = true
        window.clearTimeout(timer)
        timer = undefined
        return
      }
      pending = true
      if (running || timer !== undefined) return
      timer = window.setTimeout(() => {
        timer = undefined
        void sync()
      }, delay)
    }

    async function sync() {
      if (stopped || signal.aborted || running) return
      if (document.hidden) {
        missedWhileHidden = true
        return
      }
      missedWhileHidden = false
      pending = false
      running = true
      const syncStartedAt = Date.now()
      let failed = false
      let wait = 1000
      try {
        const tail = await fetchLogTail(
          limit => api.getLogLines(selectedLog, 0, limit, signal, true), lineCount,
        )
        if (signal.aborted) return
        setSnapshot({ log: selectedLog, lines: tail.lines, total: tail.total })
        setError('')
        failures = 0
      } catch (reason) {
        if (signal.aborted) return
        failed = true
        stopped = !transient(reason) || ++failures >= 4
        pending = !stopped
        if (stopped) {
          stream?.stop()
          setStreamState('paused')
        }
        wait = retryDelay(failures, reason)
        setError(`日志同步失败，内容可能有缺口：${reason instanceof Error ? reason.message : '读取失败'}${stopped ? '，请手动刷新' : ''}`)
      } finally {
        running = false
        if (!signal.aborted) {
          setLoading(false)
          const trailing = resolveTrailingLogSyncDelay({
            pending,
            failed,
            retryWaitMs: wait,
            lastBroadcastAt,
            syncStartedAt,
            recheckedBroadcastAt,
          })
          recheckedBroadcastAt = trailing.nextRecheckedBroadcastAt
          if (trailing.delay !== null) {
            schedule(trailing.delay)
          }
        }
      }
    }

    function onVisibilityChange() {
      if (document.hidden) {
        if (timer !== undefined || pending) {
          missedWhileHidden = true
        }
        window.clearTimeout(timer)
        timer = undefined
      } else if (missedWhileHidden && !stopped && !signal.aborted) {
        missedWhileHidden = false
        schedule(0)
      }
    }

    const stream = active && liveStream ? watchSocket({
      url: () => logSocketUrl(selectedLog),
      probe: async () => {
        const { Items } = await api.getLogs(signal)
        if (!Items.some(file => file.Name === selectedLog)) throw new Error('日志文件已不存在')
      },
      state: (status, reason) => {
        setStreamState(status)
        setStreamError(reason ?? '')
      },
      opened: () => schedule(0),
      message: raw => {
        if (isActiveLogFile(selectedLog, utcDay(Date.now() + serverOffset.current))
          && parseLogStreamMessage(raw).length) {
          lastBroadcastAt = Date.now()
          schedule(1000)
        }
      },
    }) : undefined
    document.addEventListener('visibilitychange', onVisibilityChange)
    void sync()
    return () => {
      controller.abort()
      stream?.stop()
      window.clearTimeout(timer)
      document.removeEventListener('visibilitychange', onVisibilityChange)
    }
  }, [selectedLog, lineCount, liveStream, active, day, retry])

  useEffect(() => {
    if (followBottomRef.current && containerRef.current) {
      containerRef.current.scrollTop = containerRef.current.scrollHeight
    }
  }, [lines])

  const parsedLines = useMemo<ParsedLogLine[]>(
    () =>
      lines.map(text => {
        const level = logLevel(text)
        return {
          text,
          level,
          className: level ? LEVEL_TONE_CLASS[level] : 'text-ink',
        }
      }),
    [lines],
  )

  const displayed = useMemo(
    () => (levelFilter ? parsedLines.filter(item => item.level === levelFilter) : parsedLines),
    [parsedLines, levelFilter],
  )

  return (
    <div className="flex flex-col h-[calc(100vh-112px)]">
      <PageHeader
        title="日志"
        className="mb-3"
        actions={
          <div className="flex flex-wrap items-center gap-2">
            {logFiles.length > 0 && (
              <div className="w-56">
                <Select
                  value={selectedLog}
                  onValueChange={name => {
                    pinnedLog.current = liveStream && isActiveLogFile(name, day) ? null : name
                    selectLog(name)
                    setLevelFilter('')
                  }}
                  options={logFiles.map(f => ({ value: f.Name, label: `${f.Name} (${formatBytes(f.Size)})` }))}
                />
              </div>
            )}
            <div className="w-28">
              <Select
                value={levelFilter}
                onValueChange={v => setLevelFilter(v as '' | LogLevel)}
                options={LOG_LEVEL_OPTIONS}
              />
            </div>
            <div className="w-28">
              <Select
                value={String(lineCount)}
                onValueChange={v => setLineCount(Number(v))}
                options={[
                  { value: '100', label: '100 行' },
                  { value: '200', label: '200 行' },
                  { value: '500', label: '500 行' },
                  { value: '1000', label: '1000 行' },
                  { value: '2000', label: '2000 行' },
                ]}
              />
            </div>
            <label className="inline-flex h-9 items-center gap-2 rounded-lg border border-line bg-surface px-2.5 text-xs text-ink-muted cursor-pointer">
              <Switch
                disabled={!active}
                checked={active && liveStream}
                onCheckedChange={checked => {
                  pinnedLog.current = checked ? null : selectedLog
                  setLiveStream(checked)
                  if (checked) setFollowBottom(true)
                }}
                aria-label="实时追踪"
              />
              <span>实时</span>
            </label>
            <Button variant="secondary" size="icon" title="刷新" onClick={() => { void refreshList(); setRetry(n => n + 1) }}>
              <RefreshCw className="h-4 w-4" />
            </Button>
            {!followBottom && (
              <Button
                variant="secondary"
                size="icon"
                title="滚动到底部"
                onClick={() => {
                  setFollowBottom(true)
                  if (containerRef.current) {
                    containerRef.current.scrollTop = containerRef.current.scrollHeight
                  }
                }}
              >
                <ArrowDownToLine className="h-4 w-4" />
              </Button>
            )}
          </div>
        }
      />

      <div className="mb-2 flex items-center justify-between text-xs text-ink-faint tabular-nums">
        <span>
          {levelFilter ? `${displayed.length} / ${lines.length} 行` : `${displayed.length} 行`}（总计 {totalLines}）
        </span>
        {!active && selectedLog ? <Badge>历史日志</Badge> : liveStream && active && (
          <Badge tone={streamState === 'live' && !error ? 'success' : 'warning'}>
            {streamState === 'live' ? (error ? '同步异常' : '实时连接')
              : streamState === 'paused' ? '连接已暂停' : streamState === 'waiting' ? '等待重连' : '连接中'}
          </Badge>
        )}
      </div>
      {(listError || streamError || error) && (
        <div className="mb-2 text-sm text-danger" role="alert">
          {[listError, streamError, error].filter(Boolean).join('。')}
          <Button size="sm" onClick={() => { void refreshList(); setRetry(n => n + 1) }}>重试</Button>
        </div>
      )}

      <div
        ref={containerRef}
        className="flex-1 overflow-auto rounded-xl border border-line bg-code px-4 py-3 font-mono text-xs leading-relaxed"
        onScroll={() => {
          if (!containerRef.current) return
          const { scrollTop, scrollHeight, clientHeight } = containerRef.current
          const atBottom = scrollHeight - scrollTop - clientHeight < 40
          if (!atBottom && followBottomRef.current) setFollowBottom(false)
          else if (atBottom && !followBottomRef.current) setFollowBottom(true)
        }}
      >
        {loading ? (
          <div className="text-ink-faint">加载中...</div>
        ) : displayed.length === 0 ? (
          <div className="text-ink-faint">{levelFilter ? '无匹配日志' : '日志为空'}</div>
        ) : (
          displayed.map((item, i) => (
            <div key={i} className={cn('whitespace-pre-wrap break-all py-0.5', item.className)}>
              {item.text}
            </div>
          ))
        )}
      </div>
    </div>
  )
}
