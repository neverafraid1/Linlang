import type {
  ArchiveDecision, ArchiveDiagnosticKind, ArchiveEditionBucketRule, ArchiveEvidence, ArchiveImportDiagnostic,
  ArchiveJob, ArchiveJobStatus, ArchiveMediaType, ArchiveQualityProfileConfig, ArchiveResolveAction,
  ArchiveResolveRequest, ArchiveTask, UpsertArchiveTaskRequest,
} from '../api'

export function newTask(): UpsertArchiveTaskRequest {
  const recycle = () => ({ recycle_dir: { path: '', retention_days: 30 } })
  return {
    Name: '', Enabled: false, SourcePath: '', DefaultLibraryId: 0, DefaultDestRoot: '',
    CategoryLibraryMap: {}, NamingRuleId: '', MovieProfileId: null, TvProfileId: null,
    FilterConfig: {
      fallback_poll_enabled: true, fallback_poll_interval_secs: 300, stability_window_secs: 15,
      min_filesize_mb: 50, ignore_keywords: ['sample', 'trailer', 'bonus', '.tmp'],
      disc_policy: 'needs_confirmation', sync_sidecar_subtitles: true, cleanup_empty_source_dirs: true,
    },
    WashConfig: {
      wash_mode: 'meta_weight', tie_band: 0.5, upgrade_margin: 1, identity_policy: 'unique_strong_match',
      same_name_policy: 'disambiguate',
    },
    DisposalConfig: {
      replaced_old_disposal: recycle(), lower_quality_source_disposal: recycle(), hard_reject_source_disposal: recycle(),
    },
  }
}

export function taskRequest(task: ArchiveTask): UpsertArchiveTaskRequest {
  const { Id, HasWebhookSecret, LastRunAt, CreatedAt, UpdatedAt, ...settings } = task
  return settings
}

export function validateTaskLimits(tie: number, margin: number, interval: number) {
  if (!(0 <= tie && tie <= margin && margin <= 100)) return '请满足 0 ≤ 平局区间 ≤ 升级门槛 ≤ 100'
  if (!Number.isInteger(interval) || interval < 60 || interval > 86400) return '兜底刷新间隔须为 60 至 86400 秒的整数'
  return ''
}

export function archiveRoute(path: string, prefixes: string[] | null) {
  if (!prefixes || !path.startsWith('/')) return '路由未知'
  return prefixes.some(prefix => {
    const root = prefix.replace(/\/+$/, '')
    return prefix.startsWith('/') && (path === root || path.startsWith(root + '/'))
  }) ? 'CloudDrive2' : '本地盘'
}

export const jobStatuses = {
  observing: { label: '稳定性观察', tone: 'neutral' },
  queued: { label: '排队中', tone: 'neutral' },
  evaluating: { label: '评估中', tone: 'accent' },
  needs_confirmation: { label: '待确认', tone: 'warning' },
  deferred_in_use: { label: '等待播放结束', tone: 'warning' },
  moving: { label: '移动中', tone: 'accent' },
  disposing_old: { label: '处置旧版', tone: 'accent' },
  rejecting_source: { label: '处置源文件', tone: 'accent' },
  completed: { label: '已完成', tone: 'success' },
  skipped: { label: '已跳过', tone: 'neutral' },
  failed_needs_review: { label: '失败待复核', tone: 'danger' },
} as const satisfies Record<ArchiveJobStatus, { label: string; tone: string }>

type ReviewJob = Pick<ArchiveJob, 'Status' | 'CommittedContentRevision' | 'TaskId'>

export function allowedResolveActions(job: ReviewJob): ArchiveResolveAction[] {
  if (job.Status !== 'needs_confirmation' && job.Status !== 'failed_needs_review') return []
  if (job.CommittedContentRevision != null || job.TaskId == null) return ['abandon']
  return ['wash_replace', 'keep_multi_version', 'discard_source', 'retry', 'abandon']
}

export function canReviewJob(job: ReviewJob) {
  return allowedResolveActions(job).length > 0
}

const decisions: Record<string, string> = {
  unidentified: '低置信度', disc_package: '原盘', missing_video: '缺失视频信息',
  multiple_incumbents: '多旧版', partial_episode_overlap: '多集重叠', incomplete_evidence: '证据不完整',
  tie_band: '平局', name_collision: '同名冲突', manual: '人工裁决', invalid_config: '配置无效',
  hard_reject: '硬拒收', new_arrival: '新入库', keep_multi_version: '保留多版本',
  needs_confirmation: '待确认', skip_existing: '已存在', wash_upgrade: '洗版升级',
  skip_below_margin: '未达升级门槛', reject_lower_quality: '质量偏低', discard_source: '丢弃新文件',
  deferred_in_use: '等待播放结束', ignored: '已忽略', abandon: '忽略放弃',
}

export function decisionLabel(decision: string | null, score?: ArchiveDecision | null) {
  const key = (!decision || decision === 'needs_confirmation') && score?.decision === 'needs_confirmation'
    ? score.reason : decision ?? score?.decision
  return key ? decisions[key] ?? key : '尚未判定'
}

export const dimensionLabels: Record<string, string> = {
  video_format: '分辨率', audio_codec: '音轨', resource_type: '片源', dolby_vision: '杜比视界 DV',
  file_extension: '扩展名', dynamic_range: '动态范围 HDR', color_depth: '色深', video_codec: '视频编码',
  subtitle: '字幕', release_group: '发布组', frame_rate: '帧率',
}

export function evidenceText(value?: ArchiveEvidence) {
  if (value === undefined || value === 'unknown') return 'Unknown'
  return value === 'absent' ? '无' : value.known
}

export function diffEvidence(old?: ArchiveEvidence, incoming?: ArchiveEvidence) {
  if (!old || !incoming || old === 'unknown' || incoming === 'unknown') return 'unknown'
  if (old === 'absent' || incoming === 'absent') return old === incoming ? 'same' : 'changed'
  return old.known === incoming.known ? 'same' : 'changed'
}

export function scoreDelta(old: number | null | undefined, incoming: number | null | undefined) {
  return old == null || incoming == null ? null : incoming - old
}

const diagnostics: Record<ArchiveDiagnosticKind, string> = {
  hard_reject_suggested: '建议硬拒收', unsupported_regex: '不支持的正则', unsupported_score: '不支持的分值',
  unsupported_keyword: '不支持的关键词', missing_section: '缺少配置段',
}

export function formatDiagnostic(d: ArchiveImportDiagnostic) {
  return [diagnostics[d.kind] ?? d.kind, d.location, d.source, d.message].join(' · ')
}

export function importAllowed(items: Pick<ArchiveImportDiagnostic, 'kind'>[], accepted: boolean) {
  return items.length === 0 || (accepted && items.every(d =>
    d.kind === 'hard_reject_suggested' || d.kind === 'missing_section'))
}

// The empty SY request supplies the server's current tiers, buckets and naming defaults.
export function profilePreset(base: ArchiveQualityProfileConfig, preset: 'remux' | 'web') {
  const config = structuredClone(base)
  for (const dimension of config.dimensions) {
    if (dimension.name === 'resource_type') {
      dimension.weight = preset === 'remux' ? 1.6 : 1
      for (const tier of dimension.tiers) {
        if (preset === 'web' && tier.pattern === '(?i)WEB-DL') tier.score = 20
        if (preset === 'remux' && tier.pattern === '(?i)Remux') tier.score = 30
      }
    }
    if (preset === 'web' && dimension.name === 'video_format') dimension.weight = 1.6
  }
  return config
}

// Only the final bucket may have a null pattern. One fallback means all editions compete together.
export function singleBucket(buckets: ArchiveEditionBucketRule[]) {
  const fallback = buckets[buckets.length - 1]
  if (fallback?.pattern !== null) throw new Error('缺少兜底桶')
  return [fallback]
}

export interface IdentityDraft {
  media: ArchiveMediaType | ''
  ids: Record<string, string>
  season: string
  start: string
  end: string
}

export function initialReviewTarget(
  targetVersionId: number | null | undefined,
  incumbents: ReadonlyArray<{ version_id: number }>,
): number | undefined {
  const validTarget = typeof targetVersionId === 'number' && Number.isSafeInteger(targetVersionId) && targetVersionId > 0
    ? targetVersionId
    : undefined
  if (validTarget !== undefined && (incumbents.length === 0 || incumbents.some(v => v.version_id === validTarget))) {
    return validTarget
  }
  return incumbents.length === 1 ? incumbents[0].version_id : undefined
}

export function resolveSelectedReviewTarget(
  incumbents: ReadonlyArray<{ version_id: number }>,
  target: number | undefined,
  manualId: string,
): number | undefined {
  if (incumbents.length > 0) {
    return target !== undefined && incumbents.some(v => v.version_id === target) ? target : undefined
  }
  const trimmed = manualId.trim()
  return /^[1-9]\d*$/.test(trimmed) ? Number(trimmed) : undefined
}

export function buildResolution(action: ArchiveResolveAction, draft: IdentityDraft, target?: number) {
  const body: ArchiveResolveRequest = { Action: action }
  if (action === 'discard_source' || action === 'abandon') return body
  if (action === 'wash_replace') {
    if (!target || !Number.isSafeInteger(target) || target < 1) throw new Error('请指定要替换的库内版本')
    body.TargetVersionId = target
  }
  if (draft.media) body.MediaType = draft.media
  const ids = Object.entries(draft.ids).filter(([, value]) => value !== '')
  if (ids.some(([key, value]) => !(/^(Tmdb|Tvdb)$/i.test(key) ? /^[1-9]\d*$/.test(value) : /^tt\d+$/i.test(value)))) {
    throw new Error('请检查 TMDB、TVDB 或 IMDb ID')
  }
  if (ids.length) body.ProviderIds = Object.fromEntries(ids)
  if (draft.media === 'Episode') {
    const { season, start, end } = draft
    if (![season, start, end || start].every(n => /^\d{1,4}$/.test(n))
      || (end && (+end < +start || +end - +start > 16))) throw new Error('请填写季、起始集和有效集尾，跨度不超过 16')
    body.SeasonNumber = +season
    body.EpisodeStart = +start
    if (end) body.EpisodeEnd = +end
  }
  return body
}
