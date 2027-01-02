import { type ReactNode } from 'react'
import { Check, Film, Globe, Layers, Sparkles, Tv, type LucideIcon } from 'lucide-react'
import { type ExternalListOutputModeDto, type Library, type VirtualOutputModeDto } from '../../api'
import { Field, Input, Textarea } from '../../components/ui/input'
import { AlertBanner, Badge } from '../../components/ui/primitives'
import { cn } from '../../lib/utils'
import type { ExternalListAdoptTarget } from '../externalListLogic'
import { type VirtualCollectionType } from '../virtualLibraryLogic'

const COLLECTION_OPTIONS: Array<{ value: VirtualCollectionType; label: string; icon: typeof Film }> = [
  { value: 'movies', label: '电影', icon: Film },
  { value: 'tvshows', label: '电视剧', icon: Tv },
  { value: 'mixed', label: '电影与剧集', icon: Layers },
]

export interface IconChoiceOption<V extends string> {
  value: V
  title: string
  description: string
  icon: LucideIcon
  disabled?: boolean
}

export function IconChoiceCards<V extends string>({
  value, options, disabled, gridClassName = 'grid grid-cols-1 sm:grid-cols-2 gap-2.5',
  dimInactiveWhenDisabled = false, onChange,
}: {
  value: V
  options: ReadonlyArray<IconChoiceOption<V>>
  disabled: boolean
  gridClassName?: string
  dimInactiveWhenDisabled?: boolean
  onChange: (value: V) => void
}) {
  return (
    <div className={gridClassName}>
      {options.map(item => {
        const Icon = item.icon
        const active = value === item.value
        const itemDisabled = disabled || Boolean(item.disabled)
        return (
          <button
            key={item.value}
            type="button"
            disabled={itemDisabled}
            onClick={() => { if (!itemDisabled) onChange(item.value) }}
            className={cn(
              'flex items-start gap-3 rounded-xl border p-3.5 text-left transition-colors',
              active
                ? 'border-accent bg-accent-soft/80 text-ink'
                : 'border-line bg-surface text-ink-muted hover:border-line-strong hover:text-ink',
              (Boolean(item.disabled) || (dimInactiveWhenDisabled && disabled && !active))
                && 'opacity-50 cursor-not-allowed hover:border-line hover:text-ink-muted',
            )}
          >
            <Icon className={cn('mt-0.5 h-4 w-4 shrink-0', active ? 'text-accent' : 'text-ink-faint')} />
            <div className="min-w-0">
              <div className="text-[13px] font-semibold text-ink">{item.title}</div>
              <div className="mt-0.5 text-xs text-ink-muted leading-snug">{item.description}</div>
            </div>
          </button>
        )
      })}
    </div>
  )
}

const SMART_RULE_OUTPUT_MODE_OPTIONS: ReadonlyArray<IconChoiceOption<VirtualOutputModeDto>> = [
  {
    value: 'virtual_library',
    title: '虚拟媒体库',
    description: '作为客户端首页顶层的一级动态媒体库栏目展示（支持每用户独立未看过滤与「猜你喜欢」推荐）',
    icon: Sparkles,
  },
  {
    value: 'collection',
    title: '智能合集（BoxSet）',
    description: '按筛选条件自动生成并维护全局 BoxSet 合集（出现在「合集」页与电影/剧集库合集中）',
    icon: Layers,
  },
]

const EXTERNAL_LIST_OUTPUT_MODE_OPTIONS: ReadonlyArray<IconChoiceOption<ExternalListOutputModeDto>> = [
  { value: 'virtual_library', title: '虚拟媒体库', description: '在客户端首页作为独立媒体库展示', icon: Globe },
  { value: 'collection', title: '智能合集 (BoxSet)', description: '在 Emby 合集里自动维护排序与成员', icon: Layers },
]

interface ChoiceProps<T> {
  value: T
  disabled: boolean
  onChange: (value: T) => void
}

export function CollectionTypeChoice({ value, disabled, onChange }: ChoiceProps<VirtualCollectionType>) {
  return (
    <Field label="内容类型">
      <div className="grid grid-cols-3 gap-2">
        {COLLECTION_OPTIONS.map(option => {
          const Icon = option.icon
          const active = value === option.value
          return (
            <button
              key={option.value}
              type="button"
              disabled={disabled}
              onClick={() => onChange(option.value)}
              className={cn(
                'flex h-9 items-center justify-center gap-1.5 rounded-lg border px-2 text-xs font-medium transition-colors',
                active
                  ? 'border-accent bg-accent-soft text-accent font-semibold'
                  : 'border-line bg-surface text-ink-muted hover:border-line-strong hover:text-ink',
              )}
            >
              <Icon className="h-3.5 w-3.5 shrink-0" />
              <span className="truncate">{option.label}</span>
            </button>
          )
        })}
      </div>
    </Field>
  )
}

interface SourceLibraryProps extends ChoiceProps<string[]> {
  libraries: Library[]
  allLabel: string
  allSelected?: boolean
  onSelectAll?: () => void
}

export function SourceLibraryPicker({ libraries, value, disabled, onChange, allLabel, allSelected, onSelectAll }: SourceLibraryProps) {
  if (!libraries.length) return <div className="text-xs text-ink-faint">暂无物理媒体库</div>

  function choice(id: string | null, label: string) {
    const selected = id === null ? (allSelected ?? value.length === 0) : value.includes(id)
    return (
      <button
        key={id}
        type="button"
        disabled={disabled}
        onClick={() => {
          if (id === null) {
            if (onSelectAll) onSelectAll()
            else onChange([])
            return
          }
          onChange(selected ? value.filter(key => key !== id) : [...value, id])
        }}
        className={cn(
          'inline-flex h-8 items-center gap-1.5 rounded-full border px-3 text-xs font-medium transition-colors',
          selected
            ? 'border-accent bg-accent-soft text-accent font-semibold'
            : 'border-line bg-surface text-ink-muted hover:border-line-strong hover:text-ink',
        )}
      >
        {selected && <Check className="h-3 w-3" />}
        <span>{label}</span>
      </button>
    )
  }

  return (
    <div className="flex flex-wrap gap-2">
      {choice(null, allLabel)}
      {libraries.map(item => choice(item.Id, item.Name))}
    </div>
  )
}

export function AdoptCollectionBanner({ adoptTarget, syncBy }: { adoptTarget?: ExternalListAdoptTarget; syncBy: string }) {
  if (!adoptTarget) return null
  return (
    <AlertBanner tone="info">
      {`正在原地接管已有合集「${adoptTarget.name}」(#${adoptTarget.id})，保存后将保留原合集 ID 与已有封面并自动按${syncBy}同步成员`}
    </AlertBanner>
  )
}

export function OutputModeChoice({
  kind, value, disabled, locked, isAdopting, lockedBadgeLabel, onChange,
}: {
  kind: 'smart_rule' | 'external_list'
  value: VirtualOutputModeDto & ExternalListOutputModeDto
  disabled: boolean
  locked: boolean
  isAdopting: boolean
  lockedBadgeLabel?: string
  onChange: (value: VirtualOutputModeDto & ExternalListOutputModeDto) => void
}) {
  const lockHint = isAdopting
    ? '原地接管已有合集时固定为智能合集（BoxSet）'
    : `输出形式在创建后固定，如需切换请新建${kind === 'smart_rule' ? '规则' : '榜单'}`
  const cards = (
    <IconChoiceCards
      value={value}
      options={kind === 'smart_rule' ? SMART_RULE_OUTPUT_MODE_OPTIONS : EXTERNAL_LIST_OUTPUT_MODE_OPTIONS}
      disabled={disabled || locked}
      dimInactiveWhenDisabled={locked}
      onChange={onChange}
    />
  )

  if (kind === 'external_list') {
    return (
      <Field label="输出形式">
        {locked && lockedBadgeLabel ? (
          <div className="flex items-center gap-2.5 pt-0.5">
            <Badge tone="accent">{lockedBadgeLabel}</Badge>
            <span className="text-xs text-ink-faint">{lockHint}</span>
          </div>
        ) : cards}
      </Field>
    )
  }

  return (
    <div className="rounded-xl border border-line bg-canvas/40 p-4 space-y-3">
      <div className="flex items-center justify-between gap-2">
        <div className="text-[13px] font-semibold text-ink">输出形式</div>
        {locked && <span className="text-xs text-ink-faint">{lockHint}</span>}
      </div>
      {cards}
    </div>
  )
}

export function CollectionOverviewField({
  visible, value, disabled, onChange,
}: {
  visible: boolean
  value: string
  disabled: boolean
  onChange: (overview: string) => void
}) {
  if (!visible) return null
  return (
    <Field label="合集简介（可选）">
      <Textarea
        value={value}
        onChange={e => onChange(e.target.value)}
        placeholder="显示在客户端合集详情页的简介说明"
        disabled={disabled}
      />
    </Field>
  )
}

export function CurationLimitAndPinsFields({
  gridClassName, leadingFields, maxItemsLabel, maxItemsHint,
  maxItemsPlaceholder = '留空不限，最大 500', draft, disabled, onChange,
}: {
  gridClassName: string
  leadingFields?: ReactNode
  maxItemsLabel: string
  maxItemsHint?: string
  maxItemsPlaceholder?: string
  draft: { maxItems: string; pinnedItemIdsText: string }
  disabled: boolean
  onChange: (patch: { maxItems?: string; pinnedItemIdsText?: string }) => void
}) {
  return (
    <>
      <div className={gridClassName}>
        {leadingFields}
        <Field label={maxItemsLabel} hint={maxItemsHint}>
          <Input
            type="number"
            min={1}
            max={500}
            value={draft.maxItems}
            onChange={e => onChange({ maxItems: e.target.value })}
            placeholder={maxItemsPlaceholder}
            disabled={disabled}
          />
        </Field>
      </div>
      <Field label="置顶条目 ID" hint="填写本地媒体正整数 ID，逗号分隔，最多置顶 100 项">
        <Input
          value={draft.pinnedItemIdsText}
          onChange={e => onChange({ pinnedItemIdsText: e.target.value })}
          placeholder="例如：1024, 2048"
          className="font-mono text-xs"
          disabled={disabled}
        />
      </Field>
    </>
  )
}
