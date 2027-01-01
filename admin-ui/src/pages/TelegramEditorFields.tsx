import { useId, useState } from 'react'
import { ChevronDown, ChevronRight, Eye, EyeOff, SlidersHorizontal } from 'lucide-react'
import { Button } from '../components/ui/button'
import { Field, Input } from '../components/ui/input'
import { Badge } from '../components/ui/primitives'
import { SwitchRow } from '../components/ui/switch'
import {
  DEFAULT_TELEGRAM_API_BASE_URL, isTelegramApiBaseUrlChanged, normalizeTelegramApiBaseUrl,
  normalizeTelegramImageMode, TELEGRAM_IMAGE_MODE_LABELS, type EditorFormState,
} from './webhookLogic'

interface TelegramEditorFieldsProps {
  form: EditorFormState
  disabled?: boolean
  onChange: (updater: (prev: EditorFormState) => EditorFormState) => void
}

const timingFields: ReadonlyArray<{
  key: 'debounceSeconds' | 'maxBatchSeconds' | 'editWindowMinutes' | 'bulkDigestThreshold'
  label: string
  hint: string
  patch: (value: string) => Partial<EditorFormState>
}> = [
  { key: 'debounceSeconds', label: '防抖静默 (秒)', hint: '5–300', patch: debounceSeconds => ({ debounceSeconds }) },
  { key: 'maxBatchSeconds', label: '单批最大等待 (秒)', hint: '15–900，且 ≥ 防抖静默', patch: maxBatchSeconds => ({ maxBatchSeconds }) },
  { key: 'editWindowMinutes', label: '原地编辑窗口 (分钟)', hint: '0–60，0 表示关闭原地编辑', patch: editWindowMinutes => ({ editWindowMinutes }) },
  { key: 'bulkDigestThreshold', label: '跨片折叠阈值 (部)', hint: '0 表示关闭，或 2–50', patch: bulkDigestThreshold => ({ bulkDigestThreshold }) },
]

export function TelegramEditorFields({ form, disabled, onChange }: TelegramEditorFieldsProps) {
  const [showToken, setShowToken] = useState(false)
  const [expanded, setExpanded] = useState(false)
  const tokenHintId = useId()
  const advancedId = useId()
  const hasSavedToken = Boolean(form.id) && form.hasBotToken
  const needsNewToken = hasSavedToken && isTelegramApiBaseUrlChanged(form)
  const customProxy = normalizeTelegramApiBaseUrl(form.apiBaseUrl) !== DEFAULT_TELEGRAM_API_BASE_URL

  function update(fields: Partial<EditorFormState>) {
    onChange(prev => ({ ...prev, ...fields }))
  }

  return (
    <>
      <Field label="Bot Token">
        <div className="relative">
          <Input
            aria-label="Bot Token"
            aria-describedby={tokenHintId}
            aria-required={!hasSavedToken || needsNewToken}
            type={showToken ? 'text' : 'password'}
            autoComplete="new-password"
            spellCheck={false}
            className="pr-10 font-mono text-xs"
            disabled={disabled}
            value={form.botToken}
            onChange={event => update({ botToken: event.target.value })}
          />
          <Button
            variant="ghost"
            size="icon-sm"
            className="absolute right-1 top-1"
            aria-label={showToken ? '隐藏 Bot Token' : '显示 Bot Token'}
            disabled={disabled}
            onClick={() => setShowToken(prev => !prev)}
          >
            {showToken ? <EyeOff className="h-4 w-4" /> : <Eye className="h-4 w-4" />}
          </Button>
        </div>
        {needsNewToken ? (
          <p id={tokenHintId} role="alert" className="text-xs font-medium text-danger">
            修改 API 地址后必须重新填写 Bot Token
          </p>
        ) : (
          <p id={tokenHintId} className="text-xs leading-snug text-ink-faint">
            {hasSavedToken ? '已配置，留空保持不变' : '从 @BotFather 获取（格式如 123456789:AAH...），仅写入不回显'}
          </p>
        )}
      </Field>

      <div className="grid grid-cols-1 gap-4 sm:grid-cols-2">
        <Field label="Chat ID" hint="支持私聊、群组数字 ID 或公开频道用户名">
          <Input
            aria-label="Chat ID"
            aria-required="true"
            placeholder="-1001234567890 或 @my_channel"
            disabled={disabled}
            value={form.chatId}
            onChange={event => update({ chatId: event.target.value })}
          />
        </Field>
        <Field label="话题 ID（可选）" hint="群组启用话题后可指定发送目标">
          <Input
            aria-label="话题 ID（可选）"
            inputMode="numeric"
            placeholder="例如 42"
            disabled={disabled}
            value={form.messageThreadId}
            onChange={event => update({ messageThreadId: event.target.value })}
          />
        </Field>
      </div>

      <div className="grid grid-cols-1 items-center gap-4 sm:grid-cols-2">
        <Field label="配图模式">
          <select
            aria-label="配图模式"
            className="h-9 w-full rounded-lg border border-line-strong bg-surface dark:bg-subtle px-3 text-[13.5px] text-ink focus:border-accent focus:outline-none focus:ring-2 focus:ring-accent/25 disabled:opacity-50"
            disabled={disabled}
            value={form.imageMode}
            onChange={event => update({ imageMode: normalizeTelegramImageMode(event.target.value) })}
          >
            {Object.entries(TELEGRAM_IMAGE_MODE_LABELS).map(([value, label]) => (
              <option key={value} value={value}>{label}</option>
            ))}
          </select>
        </Field>
        <SwitchRow
          label="静音推送"
          hint="收到通知时不播放提示音"
          disabled={disabled}
          checked={form.disableNotification}
          onCheckedChange={disableNotification => update({ disableNotification })}
        />
      </div>

      <div className="rounded-xl border border-line bg-canvas/40">
        <button
          type="button"
          className="flex w-full flex-wrap items-center gap-2 rounded-xl px-3.5 py-3 text-[13px] font-medium text-ink hover:bg-subtle focus-visible:outline-accent disabled:opacity-50"
          aria-expanded={expanded}
          aria-controls={advancedId}
          disabled={disabled}
          onClick={() => setExpanded(prev => !prev)}
        >
          <SlidersHorizontal className="h-4 w-4 text-ink-muted" />
          高级与降噪设置
          <span className="ml-auto flex min-w-0 flex-wrap items-center gap-2 text-xs font-normal text-ink-muted">
            {customProxy && <Badge tone="accent">自定义反代</Badge>}
            <span className="truncate">防抖 {form.debounceSeconds}s · 编辑 {form.editWindowMinutes}m</span>
            {expanded ? <ChevronDown className="h-4 w-4" /> : <ChevronRight className="h-4 w-4" />}
          </span>
        </button>
        <div id={advancedId} hidden={!expanded} className="space-y-4 border-t border-line p-3.5">
          <Field label="API 反代地址" hint="仅支持公网 HTTPS，留空使用 Telegram 官方地址。编辑时修改地址必须重新填写 Bot Token。">
            <Input
              aria-label="API 反代地址"
              inputMode="url"
              spellCheck={false}
              placeholder={DEFAULT_TELEGRAM_API_BASE_URL}
              disabled={disabled}
              value={form.apiBaseUrl}
              onChange={event => update({ apiBaseUrl: event.target.value })}
            />
          </Field>
          <div className="grid grid-cols-1 gap-4 sm:grid-cols-2">
            {timingFields.map(({ key, label, hint, patch }) => (
              <Field key={key} label={label} hint={hint}>
                <Input
                  aria-label={label}
                  inputMode="numeric"
                  disabled={disabled}
                  value={form[key]}
                  onChange={event => update(patch(event.target.value))}
                />
              </Field>
            ))}
          </div>
        </div>
      </div>
    </>
  )
}
