import { type FormEvent, useCallback, useEffect, useMemo, useRef, useState } from 'react'
import { StringListInput } from '../components/StringListInput'
import { TelegramEditorFields } from './TelegramEditorFields'
import {
  ARCHIVE_EVENTS, buildNotificationPayload, compactUserId, DEFAULT_TELEGRAM_API_BASE_URL, emptyEditor, emptyTelegramEditor,
  fromNotificationInfo, isTelegramNotifier, isWebhookUrlChangedWithHeaders, normalizeTelegramApiBaseUrl,
  normalizeTelegramImageMode, switchEditorChannel, TELEGRAM_IMAGE_MODE_LABELS, TELEGRAM_RECOMMENDED_EVENTS,
  toggleWebhookUser, webhookScope, type EditorFormState, type NotificationChannel,
} from './webhookLogic'
import { usePendingIds } from '../lib/usePendingIds'
import { useRequestSlot } from '../lib/useRequestSlot'
import {
  CheckCircle2,
  Code2,
  History,
  Pencil,
  Plus,
  Send,
  Sparkles,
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
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from '../components/ui/dialog'
import { Field, Input, Textarea } from '../components/ui/input'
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
import { cn } from '../lib/utils'

const CATEGORY_LABELS: Record<string, string> = {
  archive: '归档与洗版',
  library: '媒体库',
  playback: '播放',
  userdata: '用户状态',
  user: '用户账号',
  scheduledtasks: '计划任务',
  system: '系统',
}

const EVENT_LABELS: Record<string, string> = {
  ...ARCHIVE_EVENTS,
  'library.new': '新增媒体入库',
  'library.deleted': '媒体已删除',
  'playback.start': '开始播放',
  'playback.pause': '暂停播放',
  'playback.unpause': '恢复播放',
  'playback.stop': '停止播放',
  'item.markplayed': '标记已看',
  'item.markunplayed': '标记未看',
  'item.rate': '收藏状态变更',
  'user.authenticated': '用户登录成功',
  'user.authenticationfailed': '用户登录失败',
  'user.created': '创建用户',
  'user.deleted': '删除用户',
  'user.passwordchanged': '修改密码',
  'user.policyupdated': '权限策略变更',
  'scheduledtasks.completed': '计划任务完成',
  'scheduledtasks.failed': '计划任务失败',
  'scheduledtasks.cancelled': '计划任务取消',
  'system.serverstartup': '服务器启动',
  'system.webhooktest': '测试事件',
  'notifications.admin': '管理员通知',
}

const MOVIEPILOT_EVENTS = [
  'library.new',
  'playback.start',
  'playback.stop',
  'item.markplayed',
]

const PLAYBACK_EVENTS = [
  'playback.start',
  'playback.pause',
  'playback.unpause',
  'playback.stop',
]

const CHANNELS: NotificationChannel[] = ['webhooks', 'telegram']

function channelName(notifierKey?: string) {
  return isTelegramNotifier(notifierKey) ? 'Telegram' : 'Webhook'
}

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

  const [editorOpen, setEditorOpen] = useState(false)
  const [form, setForm] = useState<EditorFormState>(emptyEditor)
  const [formError, setFormError] = useState('')
  const [saving, setSaving] = useState(false)
  const { pendingIds, begin, finish } = usePendingIds()
  const metadataSlot = useRequestSlot()
  const entriesSlot = useRequestSlot()
  const deliverySlot = useRequestSlot()
  const sampleSlot = useRequestSlot()
  const editorSlot = useRequestSlot()
  const mountedRef = useRef(true)
  const [testingDraft, setTestingDraft] = useState(false)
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

  const allEventIds = useMemo(
    () => categories.flatMap(cat => cat.Events.map(ev => ev.Id)),
    [categories],
  )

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

  const scope = webhookScope(form, userNameMap)
  const missingLibraryIds = form.libraryIds.filter(id => !libraryNameMap.has(id))
  const isTelegram = isTelegramNotifier(form.notifierKey)
  const urlChangedWithHeaders = !isTelegram && isWebhookUrlChangedWithHeaders(form)
  const webhookHeadersRequireAction = urlChangedWithHeaders
    && !form.clearCustomHeaders
    && !form.headersText.trim()
  const editorBusy = saving || testingDraft

  function openEditor(initialForm: EditorFormState = emptyEditor()) {
    editorSlot.begin()
    setForm(initialForm)
    setFormError('')
    setEditorOpen(true)
  }

  function closeEditor() {
    editorSlot.invalidate()
    setSaving(false)
    setTestingDraft(false)
    setEditorOpen(false)
    setForm(emptyEditor())
  }

  function toggleListValue(list: string[], value: string): string[] {
    return list.includes(value) ? list.filter(v => v !== value) : [...list, value]
  }

  function applyMoviePilotPreset() {
    setForm(prev => ({
      ...prev,
      friendlyName: prev.friendlyName || 'MoviePilot',
      enableMultipart: true,
      groupItems: false,
      eventIds: [...MOVIEPILOT_EVENTS],
    }))
    toast.info('已应用 MoviePilot 推荐配置（multipart/form-data + 逐集发送）')
  }

  function applyTelegramPreset() {
    setForm(prev => ({
      ...prev,
      friendlyName: prev.friendlyName.trim() ? prev.friendlyName : 'Telegram',
      groupItems: true,
      eventIds: [...TELEGRAM_RECOMMENDED_EVENTS],
    }))
    toast.info('已选中新增媒体入库、计划任务失败和用户登录失败，并开启同剧合并')
  }

  async function handleSave(event: FormEvent) {
    event.preventDefault()
    if (saving || testingDraft || missingLibraryIds.length) return
    const editorRev = editorSlot.current()
    setFormError('')
    const built = buildNotificationPayload(form)
    if (built.error || !built.payload) {
      setFormError(built.error || '配置无效')
      return
    }
    if (form.id && !begin(form.id)) return
    setSaving(true)
    try {
      await api.saveConfiguredNotification(built.payload)
      if (editorSlot.isCurrent(editorRev)) closeEditor()
      toast.success(`${channelName(form.notifierKey)} ${form.id ? '已更新' : '已添加'}`)
      await loadList()
    } catch (err) {
      if (editorSlot.isCurrent(editorRev)) setFormError(err instanceof Error ? err.message : `保存 ${channelName(form.notifierKey)} 失败`)
    } finally {
      if (form.id) finish(form.id)
      if (editorSlot.isCurrent(editorRev)) setSaving(false)
    }
  }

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

  async function handleTestDraft() {
    setFormError('')
    const built = buildNotificationPayload(form)
    if (built.error || !built.payload) {
      setFormError(built.error || '配置无效')
      return
    }
    const editorRev = editorSlot.current()
    setTestingDraft(true)
    try {
      const res = await api.testWebhook(built.payload)
      if (!editorSlot.isCurrent(editorRev)) return
      if (res.Ok) {
        toast.success(`测试发送成功（HTTP ${res.StatusCode ?? 200}，${res.LatencyMs}ms）`)
      } else {
        setFormError(`测试发送失败：${res.Error || `HTTP ${res.StatusCode ?? '-'}`}`)
      }
      await loadDeliveries()
    } catch (err) {
      if (editorSlot.isCurrent(editorRev)) setFormError(err instanceof Error ? err.message : '测试发送失败')
    } finally {
      if (editorSlot.isCurrent(editorRev)) setTestingDraft(false)
    }
  }

  async function openSamplePreview(multipart: boolean) {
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
  }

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

      {/* Add / Edit Dialog */}
      <Dialog open={editorOpen} onOpenChange={open => { if (!open && !saving) closeEditor() }}>
        <DialogContent className="w-[min(700px,calc(100vw-32px))]" closeDisabled={saving}>
          <DialogHeader>
            <DialogTitle>{form.id ? `编辑 ${channelName(form.notifierKey)}` : '新增通知'}</DialogTitle>
            <DialogDescription>
              {isTelegram
                ? '配置 Telegram Bot 和接收通知的聊天。请先在私聊中启动机器人，或将它加入群组或频道并授予发送权限。'
                : '配置 Emby 兼容 Webhook 目标地址、报文格式与订阅事件。对接 MoviePilot 可直接点击下方「MoviePilot 推荐」预设。'}
            </DialogDescription>
          </DialogHeader>

          <form onSubmit={handleSave} className="space-y-4">
            <div className="space-y-1.5">
              <div role="group" aria-label="通知渠道" className="grid grid-cols-2 gap-1 rounded-lg bg-subtle p-1">
                {CHANNELS.map(channel => (
                  <Button
                    key={channel}
                    variant={form.notifierKey === channel ? 'primary' : 'ghost'}
                    size="sm"
                    aria-pressed={form.notifierKey === channel}
                    disabled={Boolean(form.id) || editorBusy}
                    onClick={() => {
                      setForm(prev => switchEditorChannel(prev, channel))
                      setFormError('')
                    }}
                  >
                    {channelName(channel)}
                  </Button>
                ))}
              </div>
              {form.id && <p className="text-xs text-ink-faint">编辑已有通知时不可切换渠道</p>}
            </div>

            <div className={cn('grid grid-cols-1 gap-4', !isTelegram && 'sm:grid-cols-2')}>
              <Field label="名称">
                <Input
                  aria-label="名称"
                  disabled={editorBusy}
                  value={form.friendlyName}
                  onChange={e => setForm(prev => ({ ...prev, friendlyName: e.target.value }))}
                  placeholder={isTelegram ? '例如：家庭影视群 / 个人私聊' : '例如：MoviePilot / Home Assistant'}
                />
              </Field>

              {!isTelegram && (
                <Field label="请求格式" hint="Emby 默认及 MoviePilot 均使用 multipart/form-data">
                  <select
                    aria-label="请求格式"
                    disabled={editorBusy}
                    value={form.enableMultipart ? 'multipart' : 'json'}
                    onChange={e => setForm(prev => ({ ...prev, enableMultipart: e.target.value === 'multipart' }))}
                    className="h-9 w-full rounded-lg border border-line-strong bg-surface dark:bg-subtle px-3 text-[13.5px] text-ink focus:border-accent focus:outline-none focus:ring-2 focus:ring-accent/25"
                  >
                    <option value="multipart">multipart/form-data（Emby 默认 / MoviePilot）</option>
                    <option value="json">application/json（原始 JSON）</option>
                  </select>
                </Field>
              )}
            </div>

            {isTelegram ? (
              <TelegramEditorFields
                form={form}
                disabled={editorBusy}
                onChange={updater => {
                  setForm(updater)
                  setFormError('')
                }}
              />
            ) : (
              <Field
                label="目标 URL"
                hint="MoviePilot 示例：http://moviepilot:3000/api/v1/webhook/?token=你的令牌&source=Linlang"
              >
                <Input
                  aria-label="目标 URL"
                  disabled={editorBusy}
                  value={form.url}
                  onChange={e => {
                    setForm(prev => ({ ...prev, url: e.target.value }))
                    setFormError('')
                  }}
                  placeholder="http://192.168.1.10:3000/api/v1/webhook/?token=...&source=Linlang"
                  required
                />
              </Field>
            )}

            <div className="space-y-2 rounded-xl border border-line bg-canvas/40 p-3.5">
              <SwitchRow
                label={`启用此 ${channelName(form.notifierKey)}`}
                hint="停用后保留配置但不发送任何事件"
                disabled={editorBusy}
                checked={form.enabled}
                onCheckedChange={checked => setForm(prev => ({ ...prev, enabled: checked }))}
              />
              <div className="border-t border-line pt-2">
                <SwitchRow
                  label="合并同批入库剧集（GroupItems）"
                  hint={isTelegram
                    ? '开启后，同一部剧的新集会合并推送。可在「高级与降噪设置」中调整等待时间和原地编辑窗口。'
                    : '开启时 5 秒内同一剧集新增多集将汇总为 1 条通知；对接 MoviePilot 建议关闭以保留每集集号与路径'}
                  disabled={editorBusy}
                  checked={form.groupItems}
                  onCheckedChange={checked => setForm(prev => ({ ...prev, groupItems: checked }))}
                />
              </div>
            </div>

            {/* Events */}
            <div className="space-y-2.5">
              <div className="flex flex-wrap items-center justify-between gap-2">
                <label className="text-[13px] font-medium text-ink">
                  订阅事件（已选 {form.eventIds.length} 项）
                </label>
                <div className="flex flex-wrap items-center gap-1.5">
                  <Button
                    type="button"
                    variant="secondary"
                    size="sm"
                    disabled={editorBusy}
                    onClick={isTelegram ? applyTelegramPreset : applyMoviePilotPreset}
                  >
                    <Sparkles className="h-3.5 w-3.5" />
                    {isTelegram ? '常用入库预设' : 'MoviePilot 推荐'}
                  </Button>
                  <Button
                    type="button"
                    variant="secondary"
                    size="sm"
                    disabled={editorBusy}
                    onClick={() => setForm(prev => ({ ...prev, eventIds: [...PLAYBACK_EVENTS] }))}
                  >
                    仅播放
                  </Button>
                  <Button
                    type="button"
                    variant="ghost"
                    size="sm"
                    disabled={editorBusy}
                    onClick={() => setForm(prev => ({ ...prev, eventIds: [...allEventIds] }))}
                  >
                    全选
                  </Button>
                  <Button
                    type="button"
                    variant="ghost"
                    size="sm"
                    disabled={editorBusy}
                    onClick={() => setForm(prev => ({ ...prev, eventIds: [] }))}
                  >
                    清空
                  </Button>
                </div>
              </div>

              <div className="space-y-3 rounded-xl border border-line bg-canvas/30 p-3.5 max-h-64 overflow-y-auto">
                {categories.map(cat => (
                  <div key={cat.Id} className="space-y-1.5">
                    <div className="text-[11.5px] font-semibold uppercase tracking-wider text-ink-faint">
                      {CATEGORY_LABELS[cat.Id] || cat.Name}
                    </div>
                    <div className="grid grid-cols-1 gap-1.5 sm:grid-cols-2">
                      {cat.Events.map(ev => {
                        const checked = form.eventIds.includes(ev.Id)
                        return (
                          <label
                            key={ev.Id}
                            className={cn(
                              'flex cursor-pointer items-center gap-2 rounded-lg border px-2.5 py-1.5 text-xs transition-colors',
                              checked
                                ? 'border-accent/40 bg-accent-soft/60 text-ink'
                                : 'border-line bg-surface/60 text-ink-muted hover:bg-subtle',
                            )}
                          >
                            <input
                              type="checkbox"
                              disabled={editorBusy}
                              checked={checked}
                              onChange={() =>
                                setForm(prev => ({
                                  ...prev,
                                  eventIds: toggleListValue(prev.eventIds, ev.Id),
                                }))
                              }
                              className="h-3.5 w-3.5 accent-accent"
                            />
                            <span className="truncate font-medium">
                              {EVENT_LABELS[ev.Id] || ev.Name}
                            </span>
                            <span className="ml-auto min-w-0 break-all text-right font-mono text-[10px] text-ink-faint">
                              {ev.Id}
                            </span>
                          </label>
                        )
                      })}
                    </div>
                  </div>
                ))}
              </div>
            </div>

            {/* Scope Filters */}
            <div className="grid grid-cols-1 gap-4 sm:grid-cols-2">
              <Field
                label={`用户范围（${scope.userSummary}）`}
                hint={form.isSelfNotification
                  ? '仅通知所有者已开启。下列用户限制会保留，关闭后重新生效。'
                  : '移除最后一位用户后，将允许全部用户的事件。'}
              >
                <div className="flex flex-wrap gap-1.5 rounded-lg border border-line bg-canvas/30 p-2 min-h-[42px]">
                  {scope.missingUserIds.map(id => (
                    <button
                      key={id}
                      type="button"
                      disabled={editorBusy}
                      aria-label={`移除未知用户 ${id}`}
                      onClick={() => setForm(prev => ({ ...prev, userIds: toggleWebhookUser(prev.userIds, id) }))}
                      className="break-all rounded-full border border-danger px-2.5 py-0.5 text-xs text-danger"
                    >
                      未知用户 {id} ×
                    </button>
                  ))}
                  {users.map(u => {
                    const selected = form.userIds.some(id => compactUserId(id) === compactUserId(u.Id))
                    return (
                      <button
                        key={u.Id}
                        type="button"
                        disabled={editorBusy}
                        onClick={() =>
                          setForm(prev => ({
                            ...prev,
                            userIds: toggleWebhookUser(prev.userIds, u.Id),
                          }))
                        }
                        className={cn(
                          'rounded-full border px-2.5 py-0.5 text-xs transition-colors',
                          selected
                            ? 'border-accent bg-accent-soft text-accent font-medium'
                            : 'border-line bg-surface text-ink-muted hover:text-ink',
                        )}
                      >
                        {u.Name}
                      </button>
                    )
                  })}
                </div>
              </Field>

              <Field
                label="限定媒体库（留空 = 全部媒体库）"
                hint={missingLibraryIds.length ? '请先移除已删除的媒体库，再保存。' : undefined}
              >
                <div className="flex flex-wrap gap-1.5 rounded-lg border border-line bg-canvas/30 p-2 min-h-[42px]">
                  {missingLibraryIds.map(id => (
                    <button
                      key={id}
                      type="button"
                      disabled={editorBusy}
                      aria-label={`移除已删除媒体库 #${id}`}
                      onClick={() => setForm(prev => ({
                        ...prev,
                        libraryIds: prev.libraryIds.filter(value => value !== id),
                      }))}
                      className="rounded-full border border-danger px-2.5 py-0.5 text-xs text-danger"
                    >
                      已删除媒体库 #{id} ×
                    </button>
                  ))}
                  {libraries.map(lib => {
                    const libId = String(lib.ItemId || '')
                    if (!libId) return null
                    const selected = form.libraryIds.includes(libId)
                    return (
                      <button
                        key={libId}
                        type="button"
                        disabled={editorBusy}
                        onClick={() =>
                          setForm(prev => ({
                            ...prev,
                            libraryIds: toggleListValue(prev.libraryIds, libId),
                          }))
                        }
                        className={cn(
                          'rounded-full border px-2.5 py-0.5 text-xs transition-colors',
                          selected
                            ? 'border-accent bg-accent-soft text-accent font-medium'
                            : 'border-line bg-surface text-ink-muted hover:text-ink',
                        )}
                      >
                        {lib.Name}
                      </button>
                    )
                  })}
                </div>
              </Field>
            </div>

            <SwitchRow
              label={`仅通知所有者（${scope.owner}）`}
              hint="开启后，涉及用户的事件只匹配所有者。关闭后按用户范围筛选，未选择用户时允许全部用户。"
              checked={form.isSelfNotification}
              disabled={editorBusy}
              onCheckedChange={isSelfNotification => setForm(prev => ({ ...prev, isSelfNotification }))}
            />
            <Field label={`设备范围（${scope.deviceSummary}）`} hint="每行一个设备 ID，移除最后一项后将允许全部设备。">
              <StringListInput
                label="设备 ID"
                values={form.deviceIds}
                disabled={editorBusy}
                onChange={deviceIds => setForm(prev => ({ ...prev, deviceIds }))}
              />
            </Field>

            {/* Write-only Custom Headers */}
            {!isTelegram && (
              <Field
                label="自定义 HTTP 请求头（可选，写只读）"
                hint={
                  webhookHeadersRequireAction
                    ? undefined
                    : form.existingHeaderNames.length > 0
                      ? urlChangedWithHeaders
                        ? form.clearCustomHeaders
                          ? `已配置头：${form.existingHeaderNames.join('、')}。已勾选保存时清空全部自定义请求头。`
                          : `已配置头：${form.existingHeaderNames.join('、')}。将使用下方新填写的请求头整体覆盖。`
                        : `已配置头：${form.existingHeaderNames.join('、')}。留空保存将保留现有请求头；输入新内容将整体覆盖。`
                      : '每行一条，格式为 Header-Name: value（例如 Authorization: Bearer xxx），不会在读取接口中回显密钥。'
                }
              >
                <Textarea
                  value={form.headersText}
                  disabled={editorBusy || form.clearCustomHeaders}
                  onChange={e => {
                    setForm(prev => ({ ...prev, headersText: e.target.value }))
                    setFormError('')
                  }}
                  placeholder={'Authorization: Bearer your-secret-token\nX-Webhook-Secret: optional'}
                  className="font-mono text-xs min-h-[68px]"
                />
                {webhookHeadersRequireAction && (
                  <p role="alert" className="text-xs font-medium text-danger">
                    目标 URL 已修改，不能继续沿用已配置的请求头（{form.existingHeaderNames.join('、')}）。请重新填写请求头，或勾选下方清空选项。
                  </p>
                )}
                {form.existingHeaderNames.length > 0 && (
                  <label className="mt-1.5 flex items-center gap-2 text-xs text-ink-muted">
                    <input
                      type="checkbox"
                      disabled={editorBusy}
                      checked={form.clearCustomHeaders}
                      onChange={e => {
                        setForm(prev => ({ ...prev, clearCustomHeaders: e.target.checked }))
                        setFormError('')
                      }}
                      className="h-3.5 w-3.5 accent-accent"
                    />
                    <span>保存时清空全部已配置的自定义请求头</span>
                  </label>
                )}
              </Field>
            )}

            {formError && <div role="alert"><AlertBanner tone="error">{formError}</AlertBanner></div>}

            <DialogFooter>
              <div className="flex w-full flex-wrap items-center justify-between gap-2">
                <div className="flex items-center gap-2">
                  {!isTelegram && (
                    <Button
                      type="button"
                      variant="secondary"
                      size="sm"
                      onClick={() => void openSamplePreview(form.enableMultipart)}
                    >
                      <Code2 className="h-3.5 w-3.5" />
                      示例 Payload
                    </Button>
                  )}
                  <Button
                    type="button"
                    variant="secondary"
                    size="sm"
                    disabled={editorBusy}
                    onClick={() => void handleTestDraft()}
                  >
                    <Send className="h-3.5 w-3.5" />
                    {testingDraft ? '发送中...' : '发送测试'}
                  </Button>
                </div>
                <div className="flex items-center gap-2">
                  <Button type="button" variant="ghost" disabled={saving} onClick={closeEditor}>
                    取消
                  </Button>
                  <Button type="submit" variant="primary" disabled={editorBusy || missingLibraryIds.length > 0}>
                    {saving ? '保存中...' : '保存'}
                  </Button>
                </div>
              </div>
            </DialogFooter>
          </form>
        </DialogContent>
      </Dialog>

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
