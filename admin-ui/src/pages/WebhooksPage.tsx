import { useCallback, useEffect, useMemo, useRef, useState } from 'react'
import {
  buildNotificationPayload,
  compactUserId,
  DEFAULT_TELEGRAM_API_BASE_URL,
  emptyEditor,
  emptyTelegramEditor,
  fromNotificationInfo,
  isTelegramNotifier,
  normalizeTelegramApiBaseUrl,
  normalizeTelegramImageMode,
  TELEGRAM_IMAGE_MODE_LABELS,
  type EditorFormState,
} from './webhookLogic'
import { NotificationEditorDialog, channelName } from './webhooks/NotificationEditorDialog'
import { usePendingIds } from '../lib/usePendingIds'
import { useRequestSlot } from '../lib/useRequestSlot'
import {
  CheckCircle2,
  Code2,
  History,
  Pencil,
  Plus,
  Send,
  Trash2,
  Webhook,
  XCircle,
} from 'lucide-react'
import {
  api,
  type NotificationCategoryInfo,
  type NotificationSampleInfo,
  type User,
  type UserNotificationInfo,
  type WebhookDeliveryRecord,
} from '../api'
import { collectAllPages } from '../lib/pagination'
import { useLibraries } from '../lib/useLibraries'
import { useFeedback } from '../components/Feedback'
import { Button, RefreshButton } from '../components/ui/button'
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogHeader,
  DialogTitle,
} from '../components/ui/dialog'
import {
  AlertBanner,
  Badge,
  EmptyState,
  LoadingState,
  PageHeader,
  SectionCard,
} from '../components/ui/primitives'
import { formatDateTime } from '../lib/format'

function ChannelBadge({ notifierKey }: { notifierKey?: string }) {
  return (
    <Badge tone={isTelegramNotifier(notifierKey) ? 'accent' : 'neutral'}>
      {channelName(notifierKey)}
    </Badge>
  )
}

function EndpointSummary({ entry }: { entry: UserNotificationInfo }) {
  const telegram = isTelegramNotifier(entry.NotifierKey)
  const options = entry.Options
  const apiBaseUrl = telegram ? normalizeTelegramApiBaseUrl(options?.ApiBaseUrl) : undefined
  const isMultipart = (options?.EnableMultipartFormData ?? 'true').toLowerCase() !== 'false'
  return (
    <>
      <div className="flex flex-wrap items-center gap-2">
        <span className="truncate text-[14px] font-semibold text-ink">
          {entry.FriendlyName || `未命名 ${channelName(entry.NotifierKey)}`}
        </span>
        <ChannelBadge notifierKey={entry.NotifierKey} />
        <Badge tone={entry.Enabled ? 'success' : 'neutral'}>
          {entry.Enabled ? '已启用' : '已停用'}
        </Badge>
        {telegram ? (
          <>
            <Badge>{TELEGRAM_IMAGE_MODE_LABELS[normalizeTelegramImageMode(options?.ImageMode)]}</Badge>
            {options?.MessageThreadId && <Badge>Topic #{options.MessageThreadId}</Badge>}
            {options?.DisableNotification === 'true' && <Badge>静音推送</Badge>}
          </>
        ) : (
          <Badge tone="accent">{isMultipart ? 'multipart/form-data' : 'application/json'}</Badge>
        )}
        <Badge>{entry.GroupItems ? '同剧合并入库' : '逐集发送'}</Badge>
        {!telegram && entry.HasCustomHeaders && (
          <Badge tone="warning">自定义头 ({entry.CustomHeaderNames?.length ?? 0})</Badge>
        )}
      </div>
      <div className="truncate font-mono text-xs text-ink-muted">
        {telegram ? (
          <>
            Chat ID: {options?.ChatId || '—'}
            {apiBaseUrl && apiBaseUrl !== DEFAULT_TELEGRAM_API_BASE_URL && ` · ${apiBaseUrl}`}
          </>
        ) : options?.Url || '—'}
      </div>
    </>
  )
}

function savedNotificationPayload(entry: UserNotificationInfo): UserNotificationInfo {
  if (!isTelegramNotifier(entry.NotifierKey)) return entry
  // Reuse the editor's allowlist and write-only token handling for list actions.
  const { payload, error } = buildNotificationPayload(fromNotificationInfo(entry))
  if (!payload) throw new Error(error || 'Telegram 配置无效')
  return payload
}

export default function WebhooksPage() {
  const { toast, confirm } = useFeedback()
  const [loading, setLoading] = useState(true)
  const [error, setError] = useState('')
  const [entries, setEntries] = useState<UserNotificationInfo[]>([])
  const [categories, setCategories] = useState<NotificationCategoryInfo[]>([])
  const [users, setUsers] = useState<User[]>([])
  const { items: libraries, error: libraryError, load: reloadLibraries, refreshed: librariesReady } = useLibraries()
  const [deliveries, setDeliveries] = useState<WebhookDeliveryRecord[]>([])

  const [editorInit, setEditorInit] = useState<{ session: number; initialForm: EditorFormState } | null>(null)
  const editorSessionRef = useRef(0)
  const { pendingIds, begin, finish } = usePendingIds()
  const metadataSlot = useRequestSlot()
  const entriesSlot = useRequestSlot()
  const deliverySlot = useRequestSlot()
  const sampleSlot = useRequestSlot()
  const mountedRef = useRef(true)
  const [deliveriesLoading, setDeliveriesLoading] = useState(false)
  const [clearingDeliveries, setClearingDeliveries] = useState(false)

  const [sampleOpen, setSampleOpen] = useState(false)
  const [sampleMultipart, setSampleMultipart] = useState(true)
  const [sampleData, setSampleData] = useState<NotificationSampleInfo | null>(null)
  const [sampleLoading, setSampleLoading] = useState(false)

  const [metaError, setMetaError] = useState('')
  const [metaReady, setMetaReady] = useState(false)
  const loadMetadata = useCallback(async () => {
    const req = metadataSlot.begin()
    setMetaError('')
    setMetaReady(false)
    try {
      const [types, userList] = await Promise.all([
        api.getNotificationTypes(req.signal),
        collectAllPages(api.getUsers, 200, 500, req.signal),
      ])
      if (!req.isCurrent()) return
      setCategories(types)
      setUsers(userList)
      setMetaReady(true)
    } catch (err) {
      if (req.isCurrent()) setMetaError(err instanceof Error ? err.message : '无法加载通知类型和用户')
    }
  }, [metadataSlot])

  const loadDeliveries = useCallback(async ({ surfaceError = false }: { surfaceError?: boolean } = {}) => {
    const req = deliverySlot.begin()
    setDeliveriesLoading(true)
    try {
      const list = await api.getWebhookDeliveries(req.signal)
      if (!req.isCurrent()) return
      setDeliveries(list)
    } catch (err) {
      if (req.isCurrent() && surfaceError) {
        toast.exception(err, '刷新投递记录失败')
      }
    } finally {
      if (req.isCurrent()) setDeliveriesLoading(false)
    }
  }, [deliverySlot, toast])

  const loadList = useCallback(async () => {
    const entriesReq = entriesSlot.begin()
    const deliveryReq = deliverySlot.begin()
    setError('')
    setDeliveriesLoading(true)
    const [configuredResult, deliveriesResult] = await Promise.allSettled([
      api.getConfiguredNotifications(entriesReq.signal),
      api.getWebhookDeliveries(deliveryReq.signal),
    ])
    if (entriesReq.isCurrent()) {
      if (configuredResult.status === 'fulfilled') {
        setEntries(configuredResult.value)
      } else {
        setError(configuredResult.reason instanceof Error ? configuredResult.reason.message : '无法加载通知配置')
      }
      setLoading(false)
    }
    if (deliveryReq.isCurrent()) {
      if (deliveriesResult.status === 'fulfilled') {
        setDeliveries(deliveriesResult.value)
      } else if (configuredResult.status === 'fulfilled' && entriesReq.isCurrent()) {
        setError(deliveriesResult.reason instanceof Error ? deliveriesResult.reason.message : '无法加载投递记录')
      }
      setDeliveriesLoading(false)
    }
  }, [deliverySlot, entriesSlot])

  useEffect(() => {
    mountedRef.current = true
    void loadMetadata()
    void loadList()
    return () => {
      mountedRef.current = false
    }
  }, [loadList, loadMetadata])

  const userNameMap = useMemo(() => {
    const map = new Map<string, string>()
    for (const u of users) {
      map.set(compactUserId(u.Id), u.Name)
    }
    return map
  }, [users])

  const libraryNameMap = useMemo(() => {
    const map = new Map<string, string>()
    for (const lib of libraries) {
      if (lib.ItemId) map.set(String(lib.ItemId), lib.Name)
    }
    return map
  }, [libraries])

  const openEditor = useCallback((initialForm: EditorFormState = emptyEditor()) => {
    setEditorInit({ session: ++editorSessionRef.current, initialForm })
  }, [])

  const closeEditor = useCallback(() => {
    setEditorInit(null)
  }, [])

  async function handleDelete(entry: UserNotificationInfo) {
    if (!entry.Id) return
    const channel = channelName(entry.NotifierKey)
    const ok = await confirm({
      title: `删除 ${channel}`,
      description: `确定要删除「${entry.FriendlyName || entry.Id}」吗？删除后将立即停止投递。`,
      confirmLabel: '删除',
      danger: true,
    })
    if (!ok || !begin(entry.Id)) return
    try {
      await api.deleteConfiguredNotification(entry.Id)
      setEntries(current => current.filter(row => row.Id !== entry.Id))
      toast.success(`已删除 ${channel}`)
      await loadList()
    } catch (err) {
      toast.exception(err, `删除 ${channel} 失败`)
    } finally {
      finish(entry.Id)
    }
  }

  async function handleToggleEnabled(entry: UserNotificationInfo) {
    if (!entry.Id || !begin(entry.Id)) return
    const channel = channelName(entry.NotifierKey)
    try {
      await api.saveConfiguredNotification({
        ...savedNotificationPayload(entry),
        Enabled: !entry.Enabled,
      })
      toast.success(`${entry.Enabled ? '已停用' : '已启用'} ${channel}`)
      await loadList()
    } catch (err) {
      toast.exception(err, `切换 ${channel} 状态失败`)
    } finally {
      finish(entry.Id)
    }
  }

  async function handleTestSaved(entry: UserNotificationInfo) {
    const key = entry.Id || entry.FriendlyName
    if (!begin(key)) return
    try {
      const res = await api.testWebhook(savedNotificationPayload(entry))
      if (res.Ok) {
        toast.success(`测试发送成功（HTTP ${res.StatusCode ?? 200}，${res.LatencyMs}ms）`)
      } else {
        toast.error(`测试发送失败：${res.Error || `HTTP ${res.StatusCode ?? '-'}`}`)
      }
      await loadDeliveries()
    } catch (err) {
      toast.exception(err, '测试发送失败')
    } finally {
      finish(key)
    }
  }

  const openSamplePreview = useCallback(async (multipart: boolean) => {
    const req = sampleSlot.begin()
    setSampleMultipart(multipart)
    setSampleOpen(true)
    setSampleData(null)
    setSampleLoading(true)
    try {
      const data = await api.getWebhookSample(multipart, req.signal)
      if (!req.isCurrent()) return
      setSampleData(data)
    } catch (err) {
      if (req.isCurrent()) toast.exception(err, '获取示例 Payload 失败')
    } finally {
      if (req.isCurrent()) setSampleLoading(false)
    }
  }, [sampleSlot, toast])

  function closeSamplePreview() {
    sampleSlot.invalidate()
    setSampleOpen(false)
    setSampleLoading(false)
    setSampleData(null)
  }

  async function refreshDeliveries() {
    await loadDeliveries({ surfaceError: true })
  }

  async function handleClearDeliveries() {
    if (clearingDeliveries) return
    deliverySlot.invalidate()
    setDeliveriesLoading(false)
    setClearingDeliveries(true)
    try {
      await api.clearWebhookDeliveries()
      if (!mountedRef.current) return
      deliverySlot.invalidate()
      setDeliveries([])
      toast.success('已清空投递记录')
    } catch (err) {
      if (mountedRef.current) toast.exception(err, '清空记录失败')
    } finally {
      if (mountedRef.current) setClearingDeliveries(false)
    }
  }

  if (libraryError) {
    return (
      <AlertBanner tone="error" action={<Button size="sm" onClick={() => void reloadLibraries()}>重试</Button>}>
        {libraryError}
      </AlertBanner>
    )
  }
  if (metaError) return <AlertBanner tone="error" action={<Button onClick={() => void loadMetadata()}>重试</Button>}>{metaError}</AlertBanner>
  if (loading || !metaReady || !librariesReady) return <LoadingState />

  return (
    <div className="space-y-5">
      <PageHeader
        title="Webhooks 与通知"
        count={entries.length}
        actions={
          <>
            <Button variant="secondary" size="sm" onClick={() => { void loadMetadata(); void reloadLibraries() }}>刷新通知类型和用户</Button>
            <Button variant="secondary" size="sm" onClick={() => void openSamplePreview(true)}>
              <Code2 className="h-3.5 w-3.5" />
              示例 Payload
            </Button>
            <Button variant="primary" size="sm" onClick={() => openEditor()}>
              <Plus className="h-3.5 w-3.5" />
              新增通知
            </Button>
          </>
        }
      />

      {error && (
        <AlertBanner
          tone="error"
          action={
            <Button variant="secondary" size="sm" onClick={() => void loadList()}>
              重试
            </Button>
          }
        >
          {error}
        </AlertBanner>
      )}

      <SectionCard
        title="已配置的通知端点"
        icon={<Webhook className="h-4 w-4" />}
      >
        <p className="mb-4 text-xs text-ink-muted leading-relaxed">
          通过 Emby 4.10 Webhook 对接 MoviePilot、Home Assistant 等服务，或使用原生 Telegram Bot 向私聊、群组和频道推送通知。
          新建 Webhook 默认使用 <code className="font-mono text-ink">multipart/form-data</code>（单字段 <code className="font-mono text-ink">data</code> 承载 JSON）。
        </p>

        {entries.length === 0 ? (
          <EmptyState
            icon={<Webhook className="h-8 w-8" />}
            title="暂未配置通知端点"
            action={
              <div className="flex flex-wrap justify-center gap-2">
                <Button size="sm" onClick={() => openEditor()}>
                  <Plus className="h-3.5 w-3.5" />
                  新增 Webhook
                </Button>
                <Button size="sm" onClick={() => openEditor(emptyTelegramEditor())}>
                  <Plus className="h-3.5 w-3.5" />
                  新增 Telegram
                </Button>
              </div>
            }
          />
        ) : (
          <div className="space-y-3">
            {entries.map(entry => {
              const rowKey = entry.Id || entry.FriendlyName
              const busy = pendingIds.has(rowKey)
              return (
                <div
                  key={rowKey}
                  className="flex flex-col gap-3 rounded-xl border border-line bg-canvas/40 p-4 md:flex-row md:items-center md:justify-between"
                >
                  <div className="min-w-0 space-y-1.5">
                    <EndpointSummary entry={entry} />
                    <div className="flex flex-wrap items-center gap-1.5 text-[11.5px] text-ink-faint">
                      <span>订阅事件：{entry.EventIds.length} 项</span>
                      {entry.UserIds.length > 0 && (
                        <span>
                          · 限定用户：{entry.UserIds.map(id => userNameMap.get(compactUserId(id)) || id).join('、')}
                        </span>
                      )}
                      {entry.IsSelfNotification && <span>· 仅通知所有者</span>}
                      {entry.DeviceIds.length > 0 && <span>· 限定设备：{entry.DeviceIds.join('、')}</span>}
                      {entry.LibraryIds.length > 0 && (
                        <span>
                          · 限定媒体库：{entry.LibraryIds.map(id => libraryNameMap.get(id) || `已删除媒体库 #${id}`).join('、')}
                        </span>
                      )}
                    </div>
                  </div>

                  <div className="flex shrink-0 flex-wrap items-center gap-2">
                    <Button
                      variant="secondary"
                      size="sm"
                      disabled={busy}
                      onClick={() => void handleTestSaved(entry)}
                    >
                      <Send className="h-3.5 w-3.5" />
                      测试
                    </Button>
                    <Button
                      variant="secondary"
                      size="sm"
                      disabled={busy || !entry.Id}
                      onClick={() => void handleToggleEnabled(entry)}
                    >
                      {entry.Enabled ? '停用' : '启用'}
                    </Button>
                    <Button
                      variant="secondary"
                      size="sm"
                      disabled={busy}
                      onClick={() => openEditor(fromNotificationInfo(entry))}
                    >
                      <Pencil className="h-3.5 w-3.5" />
                      编辑
                    </Button>
                    <Button
                      variant="danger"
                      size="sm"
                      disabled={busy || !entry.Id}
                      onClick={() => void handleDelete(entry)}
                    >
                      <Trash2 className="h-3.5 w-3.5" />
                      删除
                    </Button>
                  </div>
                </div>
              )
            })}
          </div>
        )}
      </SectionCard>

      <SectionCard
        title="最近投递记录"
        icon={<History className="h-4 w-4" />}
        action={
          <div className="flex items-center gap-2">
            <RefreshButton
              onClick={() => void refreshDeliveries()}
              spinning={deliveriesLoading}
              disabled={clearingDeliveries}
            />
            {deliveries.length > 0 && (
              <Button variant="ghost" size="sm" disabled={clearingDeliveries} onClick={() => void handleClearDeliveries()}>
                {clearingDeliveries ? '清空中...' : '清空'}
              </Button>
            )}
          </div>
        }
      >
        {deliveries.length === 0 ? (
          <p className="text-xs text-ink-faint">暂无投递记录（仅保留进程内最近 50 条，路径与查询参数已脱敏）。</p>
        ) : (
          <div className="overflow-x-auto">
            <table className="w-full text-left text-xs">
              <thead>
                <tr className="border-b border-line text-ink-faint">
                  <th className="py-2 pr-3 font-medium">时间</th>
                  <th className="py-2 pr-3 font-medium">渠道</th>
                  <th className="py-2 pr-3 font-medium">端点</th>
                  <th className="py-2 pr-3 font-medium">目标主机</th>
                  <th className="py-2 pr-3 font-medium">事件</th>
                  <th className="py-2 pr-3 font-medium">状态</th>
                  <th className="py-2 pr-3 font-medium">耗时</th>
                  <th className="py-2 font-medium">详情</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-line">
                {deliveries.map((rec, idx) => (
                  <tr key={`${rec.Timestamp}-${rec.EndpointId}-${idx}`}>
                    <td className="py-2 pr-3 font-mono text-[11px] text-ink-muted whitespace-nowrap">
                      {formatDateTime(rec.Timestamp, { includeSeconds: true, rawOnInvalid: true })}
                    </td>
                    <td className="py-2 pr-3">
                      <ChannelBadge notifierKey={rec.NotifierKey} />
                    </td>
                    <td className="py-2 pr-3 font-medium text-ink whitespace-nowrap">
                      {rec.EndpointName}
                    </td>
                    <td className="py-2 pr-3 font-mono text-[11px] text-ink-muted whitespace-nowrap">
                      {rec.TargetHost}
                    </td>
                    <td className="py-2 pr-3 font-mono text-[11px] text-ink whitespace-nowrap">
                      {rec.Event}
                    </td>
                    <td className="py-2 pr-3 whitespace-nowrap">
                      {rec.Success ? (
                        <Badge tone="success">
                          <CheckCircle2 className="h-3 w-3" />
                          {rec.StatusCode ?? 200}
                        </Badge>
                      ) : (
                        <Badge tone="danger">
                          <XCircle className="h-3 w-3" />
                          {rec.StatusCode ?? '失败'}
                        </Badge>
                      )}
                    </td>
                    <td className="py-2 pr-3 font-mono text-[11px] text-ink-muted whitespace-nowrap">
                      {rec.LatencyMs} ms
                    </td>
                    <td className="py-2 text-ink-muted max-w-[260px] truncate" title={rec.Error || ''}>
                      {rec.Error || '—'}
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}
      </SectionCard>

      {editorInit && (
        <NotificationEditorDialog
          key={editorInit.session}
          initialForm={editorInit.initialForm}
          categories={categories}
          users={users}
          userNameMap={userNameMap}
          libraries={libraries}
          libraryNameMap={libraryNameMap}
          beginPending={begin}
          finishPending={finish}
          onClose={closeEditor}
          onSaved={loadList}
          onTested={loadDeliveries}
          onOpenSamplePreview={multipart => void openSamplePreview(multipart)}
        />
      )}

      {/* Sample Payload Preview Dialog */}
      <Dialog open={sampleOpen} onOpenChange={open => { if (!open) closeSamplePreview() }}>
        <DialogContent className="w-[min(640px,calc(100vw-32px))]">
          <DialogHeader>
            <DialogTitle>Emby Webhook 示例 Payload</DialogTitle>
            <DialogDescription>
              来自 <code className="font-mono">GET /Webhooks/Sample</code> 的实时报文结构预览。
            </DialogDescription>
          </DialogHeader>

          <div className="mb-3 flex items-center gap-2">
            <Button
              type="button"
              size="sm"
              variant={sampleMultipart ? 'primary' : 'secondary'}
              onClick={() => void openSamplePreview(true)}
            >
              multipart/form-data
            </Button>
            <Button
              type="button"
              size="sm"
              variant={!sampleMultipart ? 'primary' : 'secondary'}
              onClick={() => void openSamplePreview(false)}
            >
              application/json
            </Button>
          </div>

          {sampleLoading ? (
            <LoadingState />
          ) : sampleData ? (
            <div className="space-y-3">
              <div className="flex flex-wrap items-center gap-2 text-xs text-ink-muted">
                <span>Content-Type:</span>
                <Badge tone="accent">{sampleData.ContentType}</Badge>
                {sampleData.Parts[0]?.Name && (
                  <>
                    <span>Form Field:</span>
                    <Badge tone="neutral">{sampleData.Parts[0].Name}</Badge>
                  </>
                )}
              </div>
              <pre className="max-h-[55vh] overflow-auto rounded-xl border border-line bg-canvas/70 p-3.5 font-mono text-[11.5px] leading-relaxed text-ink">
                {sampleData.Parts[0]?.Body || '{}'}
              </pre>
            </div>
          ) : null}
        </DialogContent>
      </Dialog>
    </div>
  )
}
