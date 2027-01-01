import { useState } from 'react'
import { Trash2 } from 'lucide-react'
import { api, type ArchiveJob, type ArchiveJobStatus, type ArchiveFileRole } from '../../api'
import { useFeedback } from '../../components/Feedback'
import { Button } from '../../components/ui/button'
import { AlertBanner, Badge } from '../../components/ui/primitives'
import { Select } from '../../components/ui/select'
import { SwitchRow } from '../../components/ui/switch'
import { formatBytes, formatDateTime } from '../../lib/format'
import { decisionLabel, jobStatuses } from '../archiveLogic'
import { JobList } from './JobList'
import { ReviewActions } from './ReviewQueueTab'
import { comparisonVersion, Delta, ScoreDiff, scoreReport } from './ScoreDiff'
import { Editor, PathLine } from './shared'

const roles: Record<ArchiveFileRole, string> = {
  primary: '主文件', subtitle: '字幕', incumbent: '已有版本', incumbent_subtitle: '旧版字幕',
}

function HistoryEntry({ job, reload }: { job: ArchiveJob; reload: () => void }) {
  const status = jobStatuses[job.Status]
  const old = comparisonVersion(job.ScoreReport, job.TargetVersionId)
  const reviewable = job.Status === 'failed_needs_review' && job.CommittedContentRevision == null && job.TaskId
  return (
    <>
      <div className="flex flex-wrap items-center gap-2 text-sm">
        <Badge tone={status.tone}>{status.label}</Badge>
        <strong>{job.TaskNameSnapshot}</strong>
        <span>{decisionLabel(job.Decision, job.ScoreReport)}</span>
        <Delta old={old?.score} incoming={scoreReport(job.ScoreReport)?.incoming} />
        <span className="ml-auto text-xs text-ink-muted">{formatBytes(job.SourceSize)} · {formatDateTime(job.UpdatedAt)}</span>
      </div>
      <div className="space-y-1">
        <PathLine label="源文件" path={job.SourcePath} />
        <PathLine label="目标" path={job.TargetPath ?? '—'} />
        {job.RecyclePaths.map((path, i) => <PathLine key={i} label="回收路径" path={path} />)}
      </div>
      {job.ErrorMessage && <AlertBanner>{job.ErrorMessage}</AlertBanner>}
      <details className="space-y-3">
        <summary className="cursor-pointer text-xs font-medium text-accent">评分与操作明细{reviewable && ' · 人工复核'}</summary>
        <PathLine label="作业 ID" path={job.Id} />
        {reviewable ? <ReviewActions job={job} reload={reload} /> : <ScoreDiff decision={job.ScoreReport} target={job.TargetVersionId} />}
        {job.Operations.map((op, i) => (
          <div key={i} className="space-y-1 rounded-lg bg-subtle p-3">
            <Badge tone={op.done ? 'success' : 'warning'}>{roles[op.role]} · {op.done ? '已完成' : '未完成'} · {formatBytes(op.expected_size)}</Badge>
            <PathLine label="从" path={op.src_path} />
            {op.dst_path != null && <PathLine label="至" path={op.dst_path} />}
          </div>
        ))}
        {job.ScoreReport && <details>
          <summary className="cursor-pointer text-xs text-ink-muted">原始决策报告</summary>
          <pre className="max-h-80 overflow-auto rounded-lg bg-subtle p-3 text-xs">{JSON.stringify(job.ScoreReport, null, 2)}</pre>
        </details>}
      </details>
    </>
  )
}

export function HistoryTab({ revision }: { revision: number }) {
  const [status, setStatus] = useState<ArchiveJobStatus | 'all'>('all')
  const [clear, setClear] = useState(false)
  const [includeFailed, setIncludeFailed] = useState(false)
  const [generation, setGeneration] = useState(0)
  const { toast } = useFeedback()
  return (
    <div className="space-y-4">
      <div className="flex flex-wrap items-center justify-between gap-2">
        <Select className="w-44" aria-label="归档状态" value={status} onValueChange={v => setStatus(v as typeof status)}
          options={[{ value: 'all', label: '全部状态' }, ...Object.entries(jobStatuses).map(([value, s]) => ({ value, label: s.label }))]} />
        <Button variant="danger-subtle" onClick={() => { setIncludeFailed(false); setClear(true) }}>
          <Trash2 className="size-4" />一键清理历史记录
        </Button>
      </div>
      <JobList key={status + generation} revision={revision} status={status === 'all' ? undefined : status}>
        {(job, reload) => <HistoryEntry job={job} reload={reload} />}
      </JobList>
      {clear && <Editor title="清理全部任务的历史记录？" compact danger close={() => setClear(false)} submit="确认清理"
        save={async () => {
          const result = await api.archive.clearJobs(includeFailed)
          toast.success(`已清理 ${result.DeletedCount} 条归档记录`)
          setGeneration(n => n + 1)
        }}>
        <p className="text-sm leading-6 text-ink-muted">将永久移除所有已完成和已跳过的记录，包括回收路径和操作明细。清理范围不受当前筛选或页码限制。不会删除文件，在途和待确认作业均会保留。</p>
        <SwitchRow danger label="同时清理失败待复核的记录" hint="删除后无法再从历史记录中重试这些作业。"
          checked={includeFailed} onCheckedChange={setIncludeFailed} />
      </Editor>}
    </div>
  )
}
