import { useContext, useEffect, useRef, useState } from 'react'
import { Search } from 'lucide-react'
import { api, type ArchiveJob, type ArchiveResolveAction, type RemoteSearchResult } from '../../api'
import { Button } from '../../components/ui/button'
import { Field, Input } from '../../components/ui/input'
import { AlertBanner, Badge } from '../../components/ui/primitives'
import { useFeedback } from '../../components/Feedback'
import { formatBytes, formatDateTime } from '../../lib/format'
import {
  allowedResolveActions, buildResolution, decisionLabel, initialReviewTarget, resolveSelectedReviewTarget,
  type IdentityDraft,
} from '../archiveLogic'
import { Choice, JobList, PathLine } from './shared'
import { ScoreDiff, scoreReport } from './ScoreDiff'
import { ReviewCount } from './ReviewCount'

const actions: Record<ArchiveResolveAction, string> = {
  wash_replace: '洗版替换', keep_multi_version: '保留多版本', discard_source: '丢弃新文件',
  retry: '重试', abandon: '忽略放弃',
}

const providers = { Tmdb: 'TMDB', Tvdb: 'TVDB', Imdb: 'IMDb' }
function providerIds(ids: Record<string, string>) {
  const entries = Object.entries(ids)
  return Object.fromEntries(Object.keys(providers).map(name =>
    [name, entries.find(([k]) => k.toLowerCase() === name.toLowerCase())?.[1] ?? '']))
}

function IdentityEditor({ job, draft, update }: {
  job: ArchiveJob; draft: IdentityDraft; update: (patch: Partial<IdentityDraft>) => void
}) {
  const [provider, setProvider] = useState('TheMovieDb')
  const [term, setTerm] = useState(job.CandidateMatches?.[0]?.title ?? '')
  const [results, setResults] = useState<RemoteSearchResult[]>()
  const [busy, setBusy] = useState(false)
  const active = useRef<AbortController | null>(null)
  const { toast } = useFeedback()
  useEffect(() => {
    setResults(undefined)
    setBusy(false)
    return () => active.current?.abort()
  }, [draft.media, term, provider])
  const kind = draft.media === 'Episode' ? 'Series' : 'Movie'
  async function search() {
    const controller = new AbortController()
    active.current = controller
    const { signal } = controller
    setBusy(true)
    setResults(undefined)
    try {
      const matches = provider === 'library'
        ? (await api.getItems({
          UserId: api.getCurrentUserId(), Recursive: true, SearchTerm: term.trim(),
          IncludeItemTypes: kind, Fields: 'ProviderIds', Limit: 15,
        }, signal)).Items.map(item => ({ Name: item.Name, ProductionYear: item.ProductionYear, ProviderIds: item.ProviderIds ?? {} }))
        : await api.searchRemote(kind, term.trim(), undefined, undefined, provider, signal)
      if (!signal.aborted) setResults(matches)
    } catch (error) {
      if (!signal.aborted) toast.exception(error, '搜索失败')
    } finally {
      if (!signal.aborted) setBusy(false)
    }
  }
  const candidates = job.CandidateMatches?.map(m => ({ Name: m.title, ProductionYear: m.year, ProviderIds: m.provider_ids })) ?? []
  return (
    <details open={job.Decision === 'unidentified' || job.Decision === 'partial_episode_overlap'} className="space-y-3 rounded-lg bg-subtle p-3">
      <summary className="cursor-pointer text-sm font-medium">搜索与修订媒体信息</summary>
      <div className="grid gap-2 sm:grid-cols-2 xl:grid-cols-[1fr_1fr_2fr_auto] xl:items-end">
        <Choice label="媒体类型" value={draft.media} change={media => update({ media })}
          options={{ '': '自动识别', Movie: '电影', Episode: '剧集' }} />
        <Choice label="检索来源" value={provider} change={setProvider} options={{ TheMovieDb: 'TMDB', TheTVDB: 'TVDB', library: '媒体库' }} />
        <Field label="片名">
          <Input value={term} aria-label="片名" placeholder="先选择电影或剧集，再搜索片名" onChange={e => setTerm(e.target.value)}
            onKeyDown={e => { if (e.key === 'Enter' && !e.nativeEvent.isComposing && !busy && draft.media && term.trim()) void search() }} />
        </Field>
        <Button disabled={!draft.media || !term.trim() || busy} onClick={() => void search()}><Search className="size-4" />{busy ? '搜索中…' : '搜索'}</Button>
      </div>
      {results?.length === 0 && <p className="text-xs text-ink-muted">没有匹配的媒体</p>}
      <div className="max-h-40 space-y-1 overflow-y-auto">
        {(results ?? candidates).map((item, i) => {
          const ids = providerIds(item.ProviderIds)
          return (
            <button key={i} type="button" disabled={!Object.values(ids).some(Boolean)} onClick={() => update({ ids })}
              className="block w-full rounded-lg bg-surface px-3 py-2 text-left text-xs hover:text-accent disabled:opacity-50">
              {item.Name} {item.ProductionYear} · {Object.entries(ids).filter(([, id]) => id).map(([name, id]) => name + ' ' + id).join(' · ') || '无可用 ID'}
            </button>
          )
        })}
      </div>
      <div className="grid gap-3 sm:grid-cols-3">
        {Object.entries(providers).map(([key, name]) => <Field label={name + ' ID'} key={key}>
          <Input value={draft.ids[key] ?? ''} aria-label={name + ' ID'}
            onChange={e => update({ ids: { ...draft.ids, [key]: e.target.value } })} />
        </Field>)}
        {draft.media === 'Episode' && (['season', 'start', 'end'] as const).map((key, i) => {
          const label = ['季（含第 0 季）', '起始集', '结束集（可选）'][i]
          return <Field key={key} label={label}>
            <Input inputMode="numeric" aria-label={label} value={draft[key]} onChange={e => update({ [key]: e.target.value })} />
          </Field>
        })}
      </div>
    </details>
  )
}

export function ReviewActions({ job, reload }: { job: ArchiveJob; reload: () => void }) {
  const { refresh } = useContext(ReviewCount)
  const { toast, confirm } = useFeedback()
  const [busy, setBusy] = useState(false)
  const [draft, setDraft] = useState<IdentityDraft>({
    media: job.MediaType ?? '', ids: providerIds(job.ProviderIds ?? {}),
    season: String(job.SeasonNumber ?? ''), start: String(job.EpisodeStart ?? ''), end: String(job.EpisodeEnd ?? ''),
  })
  const incumbents = scoreReport(job.ScoreReport)?.incumbents ?? []
  const initialTarget = initialReviewTarget(job.TargetVersionId, incumbents)
  const [target, setTarget] = useState<number | undefined>(initialTarget)
  const [manualId, setManualId] = useState(() => (incumbents.length === 0 && initialTarget !== undefined ? String(initialTarget) : ''))
  const selected = resolveSelectedReviewTarget(incumbents, target, manualId)
  const allowed = allowedResolveActions(job)
  const abandonOnly = allowed.length === 1 && allowed[0] === 'abandon'

  async function resolve(action: ArchiveResolveAction) {
    setBusy(true)
    try {
      const body = buildResolution(action, draft, selected)
      if (action === 'discard_source' && !await confirm({
        title: '丢弃新文件？', description: '按任务的低分源文件策略回收或永久删除此文件。', danger: true, confirmLabel: actions[action],
      })) return
      await api.archive.resolve(job.Id, body)
      toast.success(action === 'abandon' ? '已跳过此文件' : '裁决已提交，等待重新核验')
      reload()
      refresh()
    } catch (error) {
      toast.exception(error, '提交裁决失败')
    } finally {
      setBusy(false)
    }
  }

  return (
    <fieldset disabled={busy} className="min-w-0 space-y-3">
      {abandonOnly ? <>
        <AlertBanner tone="info">
          {job.CommittedContentRevision != null && '媒体库变更已成功提交。'}
          {job.TaskId == null && '关联的归档任务已移除。'}
          无法再移动文件或重试。仅可选择「忽略放弃」，将此作业标记为已跳过。
        </AlertBanner>
        <ScoreDiff decision={job.ScoreReport} target={job.TargetVersionId} />
      </> : <>
        <ScoreDiff decision={job.ScoreReport} target={selected} select={setTarget} />
        {!incumbents.length && <Field label="替换目标版本 ID（仅洗版替换时必填）">
          <Input aria-label="替换目标版本 ID" inputMode="numeric" className="max-w-xs" value={manualId} onChange={e => setManualId(e.target.value)} />
        </Field>}
        <IdentityEditor job={job} draft={draft} update={patch => setDraft({ ...draft, ...patch })} />
        {incumbents.length > 1 && !selected && <p className="text-xs text-warning">当前旧版仅供比较。洗版前请先选择一个替换目标。</p>}
      </>}
      <div className="flex flex-wrap gap-2">
        {(Object.keys(actions) as ArchiveResolveAction[]).map(action => (
          <Button key={action} disabled={busy || !allowed.includes(action) || (action === 'wash_replace' && !selected)}
            onClick={() => void resolve(action)}
            variant={action === 'wash_replace' ? 'primary' : action === 'discard_source' ? 'danger-subtle' : 'secondary'}>
            {actions[action]}
          </Button>
        ))}
      </div>
    </fieldset>
  )
}

export function ReviewQueueTab({ revision }: { revision: number }) {
  return (
    <JobList revision={revision} status="needs_confirmation">
      {(job, reload) => <>
        <div className="flex flex-wrap items-center gap-2">
          <Badge tone="warning">{decisionLabel(job.Decision, job.ScoreReport)}</Badge>
          <strong className="text-sm">{job.TaskNameSnapshot}</strong>
          <span className="ml-auto text-xs text-ink-muted">{formatBytes(job.SourceSize)} · {formatDateTime(job.CreatedAt)}</span>
        </div>
        <PathLine label="源文件" path={job.SourcePath} />
        {job.TargetPath && <PathLine label="目标" path={job.TargetPath} />}
        {job.ErrorMessage && <AlertBanner>{job.ErrorMessage}</AlertBanner>}
        <ReviewActions key={`${job.Id}:${job.UpdatedAt}`} job={job} reload={reload} />
      </>}
    </JobList>
  )
}
