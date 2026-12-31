import { reconcileScrobbleOptions, scrobbleGuards, type ScrobbleEditor } from './scrobbleLogic'
import { useScrobbleDeviceFlow } from './useScrobbleDeviceFlow'
import { useCallback, useEffect, useRef, useState } from 'react'
import {
  Check,
  CheckCircle2,
  CloudDownload,
  CloudUpload,
  Copy,
  ExternalLink,
  History,
  Link2,
  Save,
  Trash2,
  Unlink,
  XCircle,
} from 'lucide-react'
import {
  api,
  type ScrobbleLogEntry,
  type ScrobbleOptionsPayload,
  type ScrobbleProviderId,
  type ScrobbleStatus,
} from '../api'
import { useFeedback } from '../components/Feedback'
import { Button, RefreshButton } from '../components/ui/button'
import {
  AlertBanner,
  Badge,
  EmptyState,
  LoadingState,
  PageHeader,
  SectionCard,
} from '../components/ui/primitives'
import { SwitchRow } from '../components/ui/switch'
import { formatDateTime } from '../lib/format'
import { invalidateUserMediaStateCaches } from '../lib/viewCache'
import { cn } from '../lib/utils'

interface Props {
  provider: ScrobbleProviderId
}

const PROVIDER_META: Record<
  ScrobbleProviderId,
  { title: string; subtitle: string; hint: string; buttonLabel: string }
> = {
  trakt: {
    title: 'Trakt',
    subtitle: '连接当前登录用户的 Trakt 账号，实时同步播放进度、已看记录，并支持双向增量同步与片库 Collection 导出。',
    hint: '点击「连接 Trakt」后打开授权页输入 8 位配对码即可完成授权，观影数据仅同步至你自己的 Trakt 账号。',
    buttonLabel: '连接 Trakt',
  },
  ducklog: {
    title: 'DuckLog',
    subtitle: '连接当前登录用户的 DuckLog（feifeiduck）账号，实时同步观影记录与续播进度，并支持云端双向增量同步。',
    hint: '点击「连接 DuckLog」后打开授权页将自动填入配对码，确认授权后自动生效，观影数据仅同步至你自己的 DuckLog 账号。',
    buttonLabel: '连接 DuckLog',
  },
}

const ACTION_LABELS: Record<string, string> = {
  'oauth.connect': '连接账号',
  'oauth.disconnect': '断开连接',
  'scrobble.start': '开始播放',
  'scrobble.pause': '暂停播放',
  'scrobble.stop': '停止 / 完播',
  'history.add': '标记已看',
  'history.remove': '取消已看',
  'favorite.add': '添加收藏',
  'favorite.remove': '取消收藏',
  'sync.import': '云端拉取',
  'sync.export': '推送到云端',
}

type BooleanOption = {
  [K in keyof ScrobbleOptionsPayload]: ScrobbleOptionsPayload[K] extends boolean ? K : never
}[keyof ScrobbleOptionsPayload]

export default function ScrobbleProviderPage({ provider }: Props) {
  const meta = PROVIDER_META[provider]
  const feedback = useFeedback()

  const [editor, setEditor] = useState<ScrobbleEditor | null>(null)
  const status = editor?.status
  const form = editor?.form
  const [logs, setLogs] = useState<ScrobbleLogEntry[]>([])
  const [loading, setLoading] = useState(true)
  const [error, setError] = useState('')
  const [logError, setLogError] = useState('')
  const [saving, setSaving] = useState(false)
  const [syncingImport, setSyncingImport] = useState(false)
  const [syncingExport, setSyncingExport] = useState(false)
  const [disconnecting, setDisconnecting] = useState(false)
  const [refreshingLogs, setRefreshingLogs] = useState(false)

  const mounted = useRef(false)
  const statusRequest = useRef<Promise<ScrobbleStatus> | null>(null)
  const logsRequest = useRef<Promise<ScrobbleLogEntry[]> | null>(null)

  const refreshLogsOnly = useCallback(async () => {
    const request = api.getScrobbleLogs(provider)
    logsRequest.current = request
    setRefreshingLogs(true)
    setLogError('')
    try {
      const data = await request
      if (logsRequest.current === request) setLogs(data)
    } catch (err) {
      if (logsRequest.current === request) setLogError(err instanceof Error ? err.message : '加载同步日志失败')
    } finally {
      if (logsRequest.current === request) setRefreshingLogs(false)
    }
  }, [provider])

  const loadData = useCallback(async (reset = false) => {
    const request = api.getScrobbleStatus(provider)
    statusRequest.current = request
    setLoading(true)
    setError('')
    void refreshLogsOnly()
    try {
      const latest = await request
      if (statusRequest.current !== request) return
      if (latest.Provider !== provider) throw new Error('同步服务与请求不匹配')
      setEditor(current => reconcileScrobbleOptions(current, latest, reset))
    } catch (err) {
      if (statusRequest.current === request) setError(err instanceof Error ? err.message : '加载同步状态失败')
    } finally {
      if (statusRequest.current === request) setLoading(false)
    }
  }, [provider, refreshLogsOnly])

  useEffect(() => {
    mounted.current = true
    void loadData()
    return () => {
      mounted.current = false
      statusRequest.current = null
      logsRequest.current = null
    }
  }, [loadData])

  const device = useScrobbleDeviceFlow(provider, meta.title, loadData)
  const { deviceFlow, activate, startingAuth, remainingSecs, pollState, pollDelay, copiedCode, handleCopyCode } = device
  const busy = saving || syncingImport || syncingExport || loading || disconnecting || device.busy
  const { isDirty, optionsBusy, conflict, canAuthorize, canDisconnect, syncDisabled } =
    scrobbleGuards(editor, saving || syncingImport || syncingExport || loading || !!error, disconnecting || device.busy)

  function setForm(next: ScrobbleOptionsPayload) {
    if (!optionsBusy) setEditor(current => current && { ...current, form: next })
  }

  function handleStartConnect() {
    if (canAuthorize && status) void device.start(status)
  }

  async function handleDisconnect() {
    if (!canDisconnect) return
    setDisconnecting(true)
    try {
      const ok = await feedback.confirm({
        title: `断开 ${meta.title} 连接`,
        description: `断开后将撤销授权并停止你的 ${meta.title} 观影同步（不会删除本地已有观看记录）。`,
        confirmLabel: '确认断开',
        danger: true,
      })
      if (!ok || !mounted.current) return
      device.cancel()
      await api.disconnectScrobble(provider)
      if (!mounted.current) return
      feedback.toast.success(`已断开 ${meta.title} 连接`)
      await loadData()
    } catch (err) {
      if (!mounted.current) return
      feedback.toast.exception(err, '断开连接失败')
      await loadData()
    } finally {
      if (mounted.current) setDisconnecting(false)
    }
  }

  async function handleSaveOptions() {
    if (!form || optionsBusy || !isDirty) return
    const payload = { ...form, ExcludedLibraryIds: [...form.ExcludedLibraryIds] }
    setSaving(true)
    try {
      await api.updateScrobbleOptions(provider, payload)
      if (!mounted.current) return
      feedback.toast.success('同步选项已保存')
      await loadData(true)
    } catch (err) {
      if (!mounted.current) return
      feedback.toast.exception(err, '保存选项失败')
    } finally {
      if (mounted.current) {
        setSaving(false)
      }
    }
  }

  async function runSync<T>(
    setSyncing: (busy: boolean) => void,
    sync: () => Promise<T>,
    successMessage: (report: T) => string,
    fallback: string,
  ) {
    if (syncDisabled) return
    setSyncing(true)
    try {
      const report = await sync()
      if (!mounted.current) return
      feedback.toast.success(successMessage(report))
      await loadData()
    } catch (err) {
      if (!mounted.current) return
      feedback.toast.exception(err, fallback)
      await refreshLogsOnly()
    } finally {
      if (mounted.current) setSyncing(false)
    }
  }

  function handleImport(forceFull: boolean) {
    return runSync(
      setSyncingImport,
      async () => {
        const report = await api.importScrobble(provider, forceFull)
        invalidateUserMediaStateCaches()
        return report
      },
      report => {
        const msg = report.SkippedUnchanged
          ? '远端记录无变化，无需更新'
          : `导入完成：已看电影 ${report.MoviesMarked}、剧集 ${report.EpisodesMarked}、续播 ${report.ProgressUpdated}`
        return report.Unmarked > 0 ? `${msg}、改为未看 ${report.Unmarked}` : msg
      },
      '从云端拉取失败',
    )
  }

  function handleExport() {
    const includeCollection = Boolean(status?.SupportsCollection && form?.SyncCollection)
    return runSync(setSyncingExport, () => api.exportScrobble(provider), report => {
      const extra = includeCollection ? `、片库 ${report.CollectionExported}` : ''
      return `推送完成：新增电影 ${report.MoviesExported}、剧集 ${report.EpisodesExported}${extra}`
    }, '推送到云端失败')
  }

  async function handleClearLogs() {
    try {
      await api.clearScrobbleLogs(provider)
      if (!mounted.current) return
      logsRequest.current = null
      setRefreshingLogs(false)
      setLogs([])
      feedback.toast.success('操作日志已清空')
    } catch (err) {
      if (!mounted.current) return
      feedback.toast.exception(err, '清空日志失败')
    }
  }

  function toggleExcludedLibrary(libraryId: string) {
    if (!form) return
    const exists = form.ExcludedLibraryIds.includes(libraryId)
    setForm({
      ...form,
      ExcludedLibraryIds: exists
        ? form.ExcludedLibraryIds.filter(id => id !== libraryId)
        : [...form.ExcludedLibraryIds, libraryId],
    })
  }

  function renderOption(key: BooleanOption, label: string, hint: string) {
    if (!form) return null
    return (
      <SwitchRow
        disabled={optionsBusy}
        label={label}
        hint={hint}
        checked={form[key]}
        onCheckedChange={value => setForm({ ...form, [key]: value })}
      />
    )
  }

  if (loading && !status) {
    return <LoadingState label={`加载 ${meta.title} 配置...`} />
  }

  return (
    <div className="space-y-6">
      <div>
        <PageHeader
          title={meta.title}
          className="mb-1.5"
          actions={
            <RefreshButton onClick={() => void loadData()} spinning={loading} disabled={busy} />
          }
        />
        <p className="text-sm text-ink-muted">{meta.subtitle}</p>
      </div>

      {error && <AlertBanner tone="error">{error}</AlertBanner>}

      {/* 账号连接与手动同步 */}
      <SectionCard
        title="账号连接"
        action={
          status?.Connected ? (
            <Badge tone={status.Enabled ? 'success' : 'warning'}>
              {status.Enabled ? '已连接' : '已暂停'}
            </Badge>
          ) : (
            <Badge tone="neutral">未连接</Badge>
          )
        }
      >
        <p className="mb-4 text-xs text-ink-muted">{meta.hint}</p>

        {status && !status.Configured && (
          <div className="mb-4">
            <AlertBanner tone="info">
              当前构建未内置 {meta.title} 客户端凭据，请使用官方发布镜像或在编译期注入 CI Secrets。
            </AlertBanner>
          </div>
        )}

        {status?.LastError && (
          <div className="mb-4">
            <AlertBanner tone="error">最近异常：{status.LastError}</AlertBanner>
          </div>
        )}

        {status && (isDirty || conflict) && (
          <div role="status" className="mb-3 flex flex-wrap items-center gap-2 text-sm text-ink-muted">
            {conflict
              ? '服务器绑定或同步选项已变化。已保留本地草稿，请核对并放弃旧草稿后再继续。'
              : '请先保存或放弃同步选项更改，再重新授权、断开连接或手动同步。'}
            <Button size="sm" variant="ghost" disabled={busy}
              onClick={() => setEditor(reconcileScrobbleOptions(editor, status, true))}>
              放弃更改
            </Button>
          </div>
        )}
        {device.busy && status?.Connected && (
          <p role="status" className="mb-3 text-sm text-ink-muted">正在授权，请完成或取消后再修改同步选项。</p>
        )}

        {status?.Connected ? (
          <div className="space-y-4">
            <div className="grid gap-3 sm:grid-cols-2 lg:grid-cols-3">
              <div className="rounded-xl border border-line bg-subtle/40 px-4 py-3">
                <div className="text-[11px] font-medium text-ink-faint">远端账号</div>
                <div className="mt-1 text-sm font-semibold text-ink">
                  {status.RemoteUsername || '已授权账号'}
                </div>
              </div>
              <div className="rounded-xl border border-line bg-subtle/40 px-4 py-3">
                <div className="text-[11px] font-medium text-ink-faint">上次同步时间</div>
                <div className="mt-1 text-sm font-semibold text-ink">
                  {formatDateTime(status.LastSyncAt, { empty: '从未同步', includeSeconds: true, rawOnInvalid: true })}
                </div>
              </div>
              <div className="rounded-xl border border-line bg-subtle/40 px-4 py-3">
                <div className="text-[11px] font-medium text-ink-faint">同步模式</div>
                <div className="mt-1 text-sm font-semibold text-ink">
                  {status.Enabled ? '实时同步 + 双向增量' : '已暂停（仅保留绑定）'}
                </div>
              </div>
            </div>

            <div className="flex flex-wrap items-center gap-2.5 pt-1">
              <Button
                variant="primary"
                size="sm"
                onClick={() => void handleImport(false)}
                disabled={syncDisabled}
              >
                <CloudDownload className={cn('h-4 w-4', syncingImport && 'animate-pulse')} />
                {syncingImport ? '正在拉取...' : '立即从云端拉取'}
              </Button>
              <Button
                variant="secondary"
                size="sm"
                onClick={() => void handleImport(true)}
                disabled={syncDisabled}
                title="忽略增量缓存，完整比对远端记录（新入库影片补齐已看状态时使用）"
              >
                全量强制拉取
              </Button>
              <Button
                variant="secondary"
                size="sm"
                onClick={() => void handleExport()}
                disabled={syncDisabled}
              >
                <CloudUpload className={cn('h-4 w-4', syncingExport && 'animate-pulse')} />
                {syncingExport ? '正在推送...' : '立即推送到云端'}
              </Button>
              <div className="flex-1" />
              <Button
                variant="secondary"
                size="sm"
                onClick={handleStartConnect}
                disabled={!canAuthorize}
              >
                <Link2 className="h-3.5 w-3.5" />
                重新授权
              </Button>
              <Button
                variant="danger"
                size="sm"
                onClick={() => void handleDisconnect()}
                disabled={!canDisconnect}
              >
                <Unlink className="h-3.5 w-3.5" />
                {disconnecting ? '断开中...' : '断开连接'}
              </Button>
            </div>
          </div>
        ) : (
          <div className="flex flex-col items-start gap-4 sm:flex-row sm:items-center sm:justify-between">
            <p className="text-sm text-ink-muted">
              尚未绑定 {meta.title} 账号。完成设备码授权后即可自动同步你的观影进度与观看历史。
            </p>
            <Button
              variant="primary"
              onClick={handleStartConnect}
              disabled={!canAuthorize}
            >
              <Link2 className="h-4 w-4" />
              {startingAuth ? '正在获取配对码...' : meta.buttonLabel}
            </Button>
          </div>
        )}

        {/* 设备码授权面板 */}
        {deviceFlow && (
          <div className="mt-5 rounded-xl border border-accent/30 bg-accent-soft/20 p-5">
            <div className="flex flex-wrap items-start justify-between gap-3">
              <div>
                <h3 className="text-sm font-semibold text-ink">
                  请前往 {meta.title} 完成设备授权
                </h3>
                <p className="mt-1 text-xs text-ink-muted">
                  {provider === 'ducklog'
                    ? '点击下方「打开授权页」将自动预填配对码，请登录并点击同意。'
                    : '点击下方「打开授权页」，输入以下配对码并同意授权。'}
                </p>
              </div>
              <Badge tone="accent">
                {remainingSecs > 0 ? `剩余 ${remainingSecs}s` : '已过期'}
              </Badge>
            </div>

            <div className="mt-4 flex flex-wrap items-center gap-3">
              <div className="flex items-center gap-2 rounded-lg border border-line bg-surface px-4 py-2.5">
                <span className="font-mono text-2xl font-bold tracking-[0.22em] text-ink select-all">
                  {deviceFlow.UserCode}
                </span>
                <Button variant="ghost" size="icon-sm" onClick={() => void handleCopyCode()} title="复制配对码">
                  {copiedCode ? (
                    <Check className="h-4 w-4 text-emerald-500" />
                  ) : (
                    <Copy className="h-4 w-4" />
                  )}
                </Button>
              </div>

              {!activate ? <span role="alert" className="text-danger">授权地址不可信，已禁止打开</span> : remainingSecs > 0 && <a
                href={activate}
                target="_blank"
                rel="noopener noreferrer"
                className="inline-flex h-10 items-center gap-1.5 rounded-lg bg-accent px-4 text-sm font-medium text-white shadow-sm transition-colors hover:bg-accent/90"
              >
                打开授权页
                <ExternalLink className="h-4 w-4" />
              </a>}

              <Button variant="secondary" size="sm" disabled={device.checking} onClick={device.cancel}>
                取消
              </Button>
            </div>

            <p className="mt-3 text-[11px] text-ink-faint">
              {pollState === 'polling' && (pollDelay ? `自动检测中，本轮等待 ${pollDelay} 秒` : '正在核对授权状态…')}
              {pollState === 'paused' && <>自动检测已暂停 <Button size="sm" onClick={device.resume}>重试</Button></>}
              {pollState === 'expired' && <>配对码已过期 <Button size="sm" disabled={!canAuthorize} onClick={handleStartConnect}>重新获取</Button></>}
            </p>
          </div>
        )}
      </SectionCard>

      {/* 同步选项 */}
      {status?.Connected && form && (
        <SectionCard
          title="同步选项"
          action={
            <Button
              variant="primary"
              size="sm"
              onClick={() => void handleSaveOptions()}
              disabled={!isDirty || optionsBusy}
            >
              <Save className="h-3.5 w-3.5" />
              {saving ? '保存中...' : '保存更改'}
            </Button>
          }
        >
          <p className="mb-3 text-xs text-ink-muted">
            实时写操作均受单账号 API 限流器保护（自动合并与 1 req/s 节流），定时同步可在「计划任务」页分别配置 {meta.title} 导入与导出周期。
          </p>
          <div className="divide-y divide-line">
            {renderOption('Enabled', `启用 ${meta.title} 同步`,
              '关闭后暂停实时上报与定时同步，但保留账号授权。',
            )}
            {renderOption('ScrobbleEnabled', '实时播放进度同步（Scrobble）',
              '在播放开始、暂停、恢复与完播时实时上报（自动去抖合并，不发送冗余心跳）。',
            )}
            {renderOption('SyncManualPlaystate', '手动标记已看 / 未看同步',
              '在客户端手动标记电影、单集、整季或整剧已看/未看时自动批量同步到云端。',
            )}
            {renderOption('SyncFavorites', '收藏状态同步',
              '收藏或取消收藏电影与剧集时同步到云端收藏列表。',
            )}
            {status.SupportsCollection && renderOption('SyncCollection', '片库 Collection 导出',
              '执行导出时将本地电影与剧集目录增量同步到 Trakt Collection。',
            )}
            {renderOption('ImportWatchedEnabled', '从云端导入已看记录',
              '拉取同步时以合并方式写入云端已看电影与剧集（取最新观看时间与最大播放次数，保留更新的本地重看续播进度）。',
            )}
            {renderOption('ImportPlaybackProgress', '从云端导入续播进度',
              '拉取同步时仅当云端暂停时间更新时，写入本地「继续观看」列表，绝不倒退本地进度。',
            )}
            {renderOption('SkipUnwatchedImport', '安全合并：跳过未看覆盖',
              '推荐开启。开启后云端缺失记录不会反向清除本地已看历史。',
            )}
          </div>

          {status.AvailableLibraries.length > 0 && (
            <div className="mt-5 border-t border-line pt-4">
              <div className="text-sm font-medium text-ink">排除媒体库</div>
              <p className="mt-0.5 text-xs text-ink-muted">
                被选中的媒体库不会触发实时同步，也不参与双向拉取/推送。
              </p>
              <div className="mt-3 flex flex-wrap gap-2">
                {status.AvailableLibraries.map(lib => {
                  const excluded = form.ExcludedLibraryIds.includes(lib.Id)
                  return (
                    <button
                      key={lib.Id}
                      type="button"
                      disabled={optionsBusy}
                      onClick={() => toggleExcludedLibrary(lib.Id)}
                      className={cn(
                        'inline-flex items-center gap-1.5 rounded-full border px-3 py-1 text-xs font-medium transition-colors',
                        excluded
                          ? 'border-amber-500/50 bg-amber-500/15 text-amber-400'
                          : 'border-line bg-surface text-ink-muted hover:border-line-strong hover:text-ink',
                      )}
                    >
                      <span>{lib.Name}</span>
                      {excluded && <span className="text-[10px]">（已排除）</span>}
                    </button>
                  )
                })}
              </div>
            </div>
          )}
        </SectionCard>
      )}

      {/* 最近同步日志 */}
      <SectionCard
        title="最近同步日志"
        action={
          <div className="flex items-center gap-2">
            <RefreshButton
              onClick={() => void refreshLogsOnly()}
              spinning={refreshingLogs}
              disabled={refreshingLogs}
            />
            {logs.length > 0 && (
              <Button variant="ghost" size="sm" onClick={() => void handleClearLogs()}>
                <Trash2 className="h-3.5 w-3.5" />
                清空
              </Button>
            )}
          </div>
        }
      >
        <p className="mb-3 text-xs text-ink-muted">
          内存中保留当前用户在该平台最近 50 条操作记录（已脱敏）。
        </p>
        {logError && <AlertBanner tone="error">{logError}</AlertBanner>}
        {logs.length === 0 ? (
          <EmptyState
            icon={<History className="h-6 w-6" />}
            title={`暂无 ${meta.title} 同步记录`}
            compact
          />
        ) : (
          <div className="divide-y divide-line">
            {logs.map((entry, index) => (
              <div
                key={`${entry.Timestamp}-${index}`}
                className="flex items-start justify-between gap-3 py-2.5 text-xs"
              >
                <div className="flex items-start gap-2.5 min-w-0">
                  {entry.Success ? (
                    <CheckCircle2 className="mt-0.5 h-4 w-4 shrink-0 text-emerald-500" />
                  ) : (
                    <XCircle className="mt-0.5 h-4 w-4 shrink-0 text-rose-500" />
                  )}
                  <div className="min-w-0">
                    <div className="flex flex-wrap items-center gap-2">
                      <span className="font-medium text-ink">
                        {ACTION_LABELS[entry.Action] || entry.Action}
                      </span>
                      <span className="text-ink-muted break-all">{entry.Detail}</span>
                    </div>
                  </div>
                </div>
                <span className="shrink-0 font-mono text-[11px] text-ink-faint">
                  {formatDateTime(entry.Timestamp, { empty: '从未同步', includeSeconds: true, rawOnInvalid: true })}
                </span>
              </div>
            ))}
          </div>
        )}
      </SectionCard>
    </div>
  )
}
