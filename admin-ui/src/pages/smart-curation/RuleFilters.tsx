import { StringListInput } from '../../components/StringListInput'
import { Field, Input, Textarea } from '../../components/ui/input'
import { RULE_RANGES, STRING_FILTERS, type StringFilter, type VirtualLibraryFormDraft } from '../virtualLibraryLogic'

interface FilterProps {
  draft: VirtualLibraryFormDraft
  saving: boolean
  updateDraft: (patch: Partial<VirtualLibraryFormDraft>) => void
}

const ranges = [
  { label: '年份范围', bounds: RULE_RANGES.year, from: 'minYear', to: 'maxYear', start: '起始年', end: '结束年' },
  { label: '评分范围（0–10）', bounds: RULE_RANGES.rating, from: 'minCommunityRating', to: 'maxCommunityRating', start: '最低', end: '最高' },
  { label: '时长范围（分钟）', bounds: RULE_RANGES.runtime, from: 'minRuntimeMinutes', to: 'maxRuntimeMinutes', start: '如 75', end: '如 120' },
] as const

function RangeField({ range, draft, saving, updateDraft }: FilterProps & { range: typeof ranges[number] }) {
  const { label, bounds, from, to, start, end } = range
  function input(key: typeof from | typeof to, placeholder: string) {
    return (
      <Input
        type="number"
        {...bounds}
        value={draft[key]}
        onChange={e => updateDraft({ [key]: e.target.value })}
        placeholder={placeholder}
        disabled={saving}
      />
    )
  }

  return (
    <Field label={label}>
      <div className="flex items-center gap-2">
        {input(from, start)}
        <span className="text-xs text-ink-faint shrink-0">~</span>
        {input(to, end)}
      </div>
    </Field>
  )
}

export default function RuleFilters(props: FilterProps) {
  const { draft, saving, updateDraft } = props
  return (
    <>
      <div className="grid grid-cols-1 sm:grid-cols-2 gap-3.5">
        <p className="text-xs text-ink-muted sm:col-span-2">每行填写一项，可包含逗号。每种条件最多 50 项。</p>
        {(Object.keys(STRING_FILTERS) as StringFilter[]).map(key => (
          <Field key={key} label={STRING_FILTERS[key]} className={key === 'People' ? 'sm:col-span-2' : undefined}>
            <StringListInput
              label={STRING_FILTERS[key]}
              values={draft.filters[key]}
              onChange={values => updateDraft({ filters: { ...draft.filters, [key]: values } })}
              limit={50}
              disabled={saving}
            />
          </Field>
        ))}
      </div>

      <Field
        label="指定 IMDb / TMDB ID 列表（可选）"
        hint="支持 tt1234567、imdb:tt1234567、tmdb:12345、tvdb:12345 或正整数 TMDB ID；填写后仅匹配包含这些外部 ID 的媒体"
      >
        <Textarea
          value={draft.externalIdsText}
          onChange={e => updateDraft({ externalIdsText: e.target.value })}
          placeholder="例如：tt0029583, tt0120762, tmdb:441705（逗号、空格或换行分隔）"
          className="min-h-[68px] font-mono text-xs"
          disabled={saving}
        />
      </Field>

      <div className="grid grid-cols-1 md:grid-cols-3 gap-3.5">
        {ranges.map(range => <RangeField key={range.from} range={range} {...props} />)}
      </div>
    </>
  )
}
