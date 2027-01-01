import { useId, useState } from 'react'
import type { ArchiveDecision, ArchiveDimensionScore, ArchiveScoreBounds, ArchiveScoreBreakdown } from '../../api'
import { Badge } from '../../components/ui/primitives'
import { cn } from '../../lib/utils'
import { diffEvidence, dimensionLabels, evidenceText, scoreDelta } from '../archiveLogic'

function number(n: number) {
  return Number(n.toFixed(3)).toString()
}

function points(value: number | null, bounds: ArchiveScoreBounds) {
  return value != null ? number(value) : `[${number(bounds.min_possible)}, ${number(bounds.max_possible)}]`
}

function Evidence({ score }: { score?: ArchiveDimensionScore }) {
  const unknown = !score || score.evidence === 'unknown'
  return (
    <td className="p-2 align-top">
      <span className={cn('break-all font-medium', unknown && 'text-warning')}>{evidenceText(score?.evidence)}</span>
      {score && <div className="mt-0.5 break-all text-xs text-ink-muted">
        {score.tier_score != null && <>{score.tier_score} × {score.weight} = </>}
        {points(score.points, score.bounds)} 分
        {score.matched_pattern && <code className="ml-2 text-ink-faint">{score.matched_pattern}</code>}
      </div>}
    </td>
  )
}

function Total({ score }: { score?: ArchiveScoreBreakdown }) {
  if (!score) return '—'
  return <>{points(score.total, score.bounds)} 分 · {score.edition_bucket}</>
}

function Size({ score }: { score?: ArchiveScoreBreakdown }) {
  if (!score) return '—'
  return score.size_gb == null ? <span className="text-warning">Unknown</span> : (
    <>{number(score.size_gb)} GiB {score.capped_size_bonus != null && <small>+{number(score.capped_size_bonus)} 分</small>}</>
  )
}

export function scoreReport(decision: ArchiveDecision | null) {
  return decision && 'report' in decision ? decision.report : undefined
}

export function comparisonVersion(decision: ArchiveDecision | null, target?: number | null) {
  const report = scoreReport(decision)
  if (!report) return
  const id = target ?? (decision?.decision === 'wash_upgrade' ? decision.version_id : undefined)
  if (id != null) return report.incumbents.find(item => item.version_id === id)
  const matching = report.incumbents.filter(o => o.score.edition_bucket === report.incoming.edition_bucket)
  return matching.length === 1 ? matching[0] : undefined
}

export function Delta({ old, incoming }: { old?: ArchiveScoreBreakdown; incoming?: ArchiveScoreBreakdown }) {
  const delta = scoreDelta(old?.total, incoming?.total)
  if (!old || !incoming) return null
  if (delta == null) return <Badge tone="warning">分差未知</Badge>
  return <Badge tone={delta > 0 ? 'success' : delta < 0 ? 'danger' : 'neutral'}>
    分差 {delta > 0 ? '+' : ''}{number(delta)}
  </Badge>
}

export function ScoreDiff({ decision, target, select }: {
  decision: ArchiveDecision | null; target?: number | null; select?: (id: number) => void
}) {
  const [local, setLocal] = useState<number>()
  const radioGroup = useId()
  if (decision?.decision === 'invalid_config') return <p className="text-danger">{decision.error}</p>
  const report = scoreReport(decision)
  if (!report) return <p className="text-xs text-ink-muted">暂无评分报告，未探测的数据无法参与对比。</p>
  const { incoming, incumbents } = report
  const current = comparisonVersion(decision, local ?? target) ?? incumbents[0]
  const old = current?.score
  const before = new Map(old?.dimensions.map(d => [d.name, d]))
  const after = new Map(incoming.dimensions.map(d => [d.name, d]))
  const keys = new Set([...after.keys(), ...before.keys()])
  return (
    <div className="space-y-3">
      {!!incumbents.length && (select || incumbents.length > 1) && (
        <div className="flex flex-wrap items-center gap-2 text-xs">
          <span className="text-ink-muted">{select ? '替换目标' : '对比版本'}</span>
          {incumbents.map(item => (
            <label key={item.version_id} className="flex cursor-pointer items-center gap-1 rounded-lg border border-line px-2 py-1.5">
              <input type="radio" name={radioGroup} className="accent-accent" checked={(select ? target : current?.version_id) === item.version_id}
                onChange={() => (select ?? setLocal)(item.version_id)} />
              #{item.version_id} · {item.score.edition_bucket} · <Size score={item.score} />
            </label>
          ))}
        </div>
      )}
      <div className="overflow-hidden rounded-lg border border-line">
        <table className="w-full table-fixed text-left text-[13px] tabular-nums">
          <thead className="bg-subtle">
            <tr><th className="w-1/5 p-2 text-xs text-ink-muted">规格</th>
              <th className="p-2">库内现有版本 {current ? '#' + current.version_id : '（无）'}</th>
              <th className="p-2">待整理新文件</th></tr>
          </thead>
          <tbody className="divide-y divide-line">
            <tr><th className="p-2 font-normal text-ink-muted">体积</th><td className="p-2"><Size score={old} /></td><td className="p-2"><Size score={incoming} /></td></tr>
            {[...keys].map(key => {
              const a = before.get(key)
              const b = after.get(key)
              const diff = old && diffEvidence(a?.evidence, b?.evidence)
              return (
                <tr key={key} className={cn(diff === 'changed' && 'bg-accent-soft/40', diff === 'unknown' && 'bg-warning-soft/60')}>
                  <th className="break-words p-2 font-normal text-ink-muted">{dimensionLabels[key] ?? key}</th>
                  {old ? <Evidence score={a} /> : <td className="p-2 text-ink-faint">—</td>}
                  <Evidence score={b} />
                </tr>
              )
            })}
            <tr className="bg-subtle font-semibold">
              <th className="p-2">总分</th><td className="break-all p-2"><Total score={old} /></td>
              <td className="break-all p-2"><Total score={incoming} /> <Delta old={old} incoming={incoming} /></td>
            </tr>
          </tbody>
        </table>
      </div>
      <p className="text-xs text-ink-faint">蓝色表示规格变化，Unknown 表示证据不足，方括号内为可能的得分区间。</p>
    </div>
  )
}
