import { type FormEvent, useMemo, useState } from 'react'
import { Code2, Send, Sparkles } from 'lucide-react'
import { api, type Library, type NotificationCategoryInfo, type User } from '../../api'
import { useFeedback } from '../../components/Feedback'
import { StringListInput } from '../../components/StringListInput'
import { Button } from '../../components/ui/button'
import { Dialog, DialogContent, DialogDescription, DialogFooter, DialogHeader, DialogTitle } from '../../components/ui/dialog'
import { Field, Input, Textarea } from '../../components/ui/input'
import { AlertBanner } from '../../components/ui/primitives'
import { SwitchRow } from '../../components/ui/switch'
import { useRequestSlot } from '../../lib/useRequestSlot'
import { cn } from '../../lib/utils'
import { TelegramEditorFields } from '../TelegramEditorFields'
import {
  ARCHIVE_EVENTS, buildNotificationPayload, compactUserId, isTelegramNotifier, isWebhookUrlChangedWithHeaders,
  switchEditorChannel, TELEGRAM_RECOMMENDED_EVENTS, toggleWebhookUser, webhookScope,
  type EditorFormState, type NotificationChannel,
} from '../webhookLogic'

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

const MOVIEPILOT_EVENTS = ['library.new', 'playback.start', 'playback.stop', 'item.markplayed']
const PLAYBACK_EVENTS = ['playback.start', 'playback.pause', 'playback.unpause', 'playback.stop']
const CHANNELS: NotificationChannel[] = ['webhooks', 'telegram']

export function channelName(notifierKey?: string) {
  return isTelegramNotifier(notifierKey) ? 'Telegram' : 'Webhook'
}

function toggleListValue(list: string[], value: string): string[] {
  return list.includes(value) ? list.filter(v => v !== value) : [...list, value]
}

interface NotificationEditorDialogProps {
  initialForm: EditorFormState
  categories: NotificationCategoryInfo[]
  users: User[]
  userNameMap: Map<string, string>
  libraries: Library[]
  libraryNameMap: Map<string, string>
  beginPending: (id: string) => boolean
  finishPending: (id: string) => void
  onClose: () => void
  onSaved: () => Promise<void>
  onTested: () => Promise<void>
  onOpenSamplePreview: (multipart: boolean) => void
}

export function NotificationEditorDialog({
  initialForm, categories, users, userNameMap, libraries, libraryNameMap,
  beginPending, finishPending, onClose, onSaved, onTested, onOpenSamplePreview,
}: NotificationEditorDialogProps) {
  const { toast } = useFeedback()
  const [form, setForm] = useState<EditorFormState>(initialForm)
  const [formError, setFormError] = useState('')
  const [saving, setSaving] = useState(false)
  const [testingDraft, setTestingDraft] = useState(false)
  const editorSlot = useRequestSlot()

  const allEventIds = useMemo(() => categories.flatMap(cat => cat.Events.map(ev => ev.Id)), [categories])
  const indexedUsers = useMemo(() => users.map(user => ({ user, compactId: compactUserId(user.Id) })), [users])
  const selectedUserCompactIds = useMemo(() => new Set(form.userIds.map(compactUserId)), [form.userIds])
  const selectedEventIds = useMemo(() => new Set(form.eventIds), [form.eventIds])
  const selectedLibraryIds = useMemo(() => new Set(form.libraryIds), [form.libraryIds])
  const scope = useMemo(() => webhookScope(form, userNameMap), [form, userNameMap])
  const missingLibraryIds = useMemo(
    () => form.libraryIds.filter(id => !libraryNameMap.has(id)),
    [form.libraryIds, libraryNameMap],
  )

  const isTelegram = isTelegramNotifier(form.notifierKey)
  const urlChangedWithHeaders = !isTelegram && isWebhookUrlChangedWithHeaders(form)
  const webhookHeadersRequireAction = urlChangedWithHeaders && !form.clearCustomHeaders && !form.headersText.trim()
  const editorBusy = saving || testingDraft

  function closeEditor() {
    editorSlot.invalidate()
    onClose()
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
    if (form.id && !beginPending(form.id)) return
    setSaving(true)
    try {
      await api.saveConfiguredNotification(built.payload)
      if (editorSlot.isCurrent(editorRev)) closeEditor()
      toast.success(`${channelName(form.notifierKey)} ${form.id ? '已更新' : '已添加'}`)
      await onSaved()
    } catch (err) {
      if (editorSlot.isCurrent(editorRev)) {
        setFormError(err instanceof Error ? err.message : `保存 ${channelName(form.notifierKey)} 失败`)
      }
    } finally {
      if (form.id) finishPending(form.id)
      if (editorSlot.isCurrent(editorRev)) setSaving(false)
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
      await onTested()
    } catch (err) {
      if (editorSlot.isCurrent(editorRev)) setFormError(err instanceof Error ? err.message : '测试发送失败')
    } finally {
      if (editorSlot.isCurrent(editorRev)) setTestingDraft(false)
    }
  }

  return (
    <Dialog open onOpenChange={open => { if (!open && !saving) closeEditor() }}>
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

          <div className="space-y-2.5">
            <div className="flex flex-wrap items-center justify-between gap-2">
              <label className="text-[13px] font-medium text-ink">订阅事件（已选 {form.eventIds.length} 项）</label>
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
                <Button type="button" variant="secondary" size="sm" disabled={editorBusy} onClick={() => setForm(prev => ({ ...prev, eventIds: [...PLAYBACK_EVENTS] }))}>
                  仅播放
                </Button>
                <Button type="button" variant="ghost" size="sm" disabled={editorBusy} onClick={() => setForm(prev => ({ ...prev, eventIds: [...allEventIds] }))}>
                  全选
                </Button>
                <Button type="button" variant="ghost" size="sm" disabled={editorBusy} onClick={() => setForm(prev => ({ ...prev, eventIds: [] }))}>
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
                      const checked = selectedEventIds.has(ev.Id)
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
                            onChange={() => setForm(prev => ({ ...prev, eventIds: toggleListValue(prev.eventIds, ev.Id) }))}
                            className="h-3.5 w-3.5 accent-accent"
                          />
                          <span className="truncate font-medium">{EVENT_LABELS[ev.Id] || ev.Name}</span>
                          <span className="ml-auto min-w-0 break-all text-right font-mono text-[10px] text-ink-faint">{ev.Id}</span>
                        </label>
                      )
                    })}
                  </div>
                </div>
              ))}
            </div>
          </div>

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
                {indexedUsers.map(({ user, compactId }) => {
                  const selected = selectedUserCompactIds.has(compactId)
                  return (
                    <button
                      key={user.Id}
                      type="button"
                      disabled={editorBusy}
                      onClick={() => setForm(prev => ({ ...prev, userIds: toggleWebhookUser(prev.userIds, user.Id) }))}
                      className={cn(
                        'rounded-full border px-2.5 py-0.5 text-xs transition-colors',
                        selected
                          ? 'border-accent bg-accent-soft text-accent font-medium'
                          : 'border-line bg-surface text-ink-muted hover:text-ink',
                      )}
                    >
                      {user.Name}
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
                    onClick={() => setForm(prev => ({ ...prev, libraryIds: prev.libraryIds.filter(value => value !== id) }))}
                    className="rounded-full border border-danger px-2.5 py-0.5 text-xs text-danger"
                  >
                    已删除媒体库 #{id} ×
                  </button>
                ))}
                {libraries.map(lib => {
                  const libId = String(lib.ItemId || '')
                  if (!libId) return null
                  const selected = selectedLibraryIds.has(libId)
                  return (
                    <button
                      key={libId}
                      type="button"
                      disabled={editorBusy}
                      onClick={() => setForm(prev => ({ ...prev, libraryIds: toggleListValue(prev.libraryIds, libId) }))}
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
                  <Button type="button" variant="secondary" size="sm" onClick={() => onOpenSamplePreview(form.enableMultipart)}>
                    <Code2 className="h-3.5 w-3.5" />
                    示例 Payload
                  </Button>
                )}
                <Button type="button" variant="secondary" size="sm" disabled={editorBusy} onClick={() => void handleTestDraft()}>
                  <Send className="h-3.5 w-3.5" />
                  {testingDraft ? '发送中...' : '发送测试'}
                </Button>
              </div>
              <div className="flex items-center gap-2">
                <Button type="button" variant="ghost" disabled={saving} onClick={closeEditor}>取消</Button>
                <Button type="submit" variant="primary" disabled={editorBusy || missingLibraryIds.length > 0}>
                  {saving ? '保存中...' : '保存'}
                </Button>
              </div>
            </div>
          </DialogFooter>
        </form>
      </DialogContent>
    </Dialog>
  )
}
