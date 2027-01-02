import { useCallback, useContext, useId, useState } from 'react'
import { Copy, Eye, FolderInput, Pencil, Play, Plus } from 'lucide-react'
import {
  api, type ArchiveCategoryTarget, type ArchiveDisposalConfig, type ArchiveSourceDisposalPolicy,
  type ArchiveTask, type Library, type UpsertArchiveTaskRequest,
} from '../../api'
import { copyText } from '../../clipboard'
import { useFeedback } from '../../components/Feedback'
import { StringListInput } from '../../components/StringListInput'
import { Button, DeleteIconButton } from '../../components/ui/button'
import { Dialog, DialogContent, DialogDescription, DialogHeader, DialogTitle } from '../../components/ui/dialog'
import { Field, Input } from '../../components/ui/input'
import { AlertBanner, Badge, Card, EmptyState, SectionCard } from '../../components/ui/primitives'
import { Select } from '../../components/ui/select'
import { Switch, SwitchRow } from '../../components/ui/switch'
import { formatDateTime } from '../../lib/format'
import { usePendingIds } from '../../lib/usePendingIds'
import { archiveRoute, decisionLabel, newTask, taskRequest, validateTaskLimits } from '../archiveLogic'
import { ReviewCount } from './ReviewCount'
import { ScoreDiff } from './ScoreDiff'
import { Choice, Editor, NumberField, PathLine, replaceAt, useQuery } from './shared'

async function loadOptions(signal: AbortSignal) {
  const [libraries, naming, profiles] = await Promise.all([
    api.getLibraries(), api.archive.namingRules.list(signal), api.archive.qualityProfiles.list(signal),
  ])
  return {
    libraries: libraries.Items.filter(l => !l.IsVirtual && ['movies', 'tvshows', 'mixed'].includes(l.CollectionType.toLowerCase())
      && Number.isSafeInteger(+l.Id) && +l.Id > 0 && l.Locations.length),
    naming, profiles,
  }
}

type TaskOptions = Awaited<ReturnType<typeof loadOptions>>

async function loadRoutes() {
  const config = await api.getCloudDriveConfig()
  if (!config.CloudDriveUrl.trim()) return { prefixes: [], push: '' }
  const mappings = await api.getCloudDrivePathMappings()
  if (mappings.Error) throw new Error(mappings.Error)
  const monitor = await api.getCloudDriveStatus().catch(() => null)
  const push = !monitor ? '状态未知' : monitor.Connected ? '已连接' : monitor.Running ? '连接中' : '未运行'
  return { prefixes: mappings.Mappings.map(m => m.ServerPrefix), push }
}

function DryRunDrawer({ task, close }: { task: ArchiveTask; close: () => void }) {
  const load = useCallback((signal: AbortSignal) => api.archive.dryRun(task.Id, { Limit: 50 }, signal), [task.Id])
  const { data, status } = useQuery(load, 0)
  return (
    <Dialog open onOpenChange={open => { if (!open) close() }}>
      <DialogContent className="left-auto right-0 top-0 h-dvh max-h-dvh w-[min(820px,100vw)] translate-x-0 translate-y-0 rounded-none p-4 sm:p-6">
        <DialogHeader>
          <DialogTitle>干跑预览 · {task.Name}</DialogTitle>
          <DialogDescription>只读试算最多 50 个文件，不移动文件或写入归档记录。</DialogDescription>
        </DialogHeader>
        {status}
        {data?.length === 0 && <EmptyState icon={<Eye />} title="没有符合条件的文件" />}
        {data?.map((item, i) => (
          <details key={item.SourcePath} open={i === 0} className="mb-3 space-y-3 rounded-xl border border-line p-3">
            <summary className="cursor-pointer text-sm">
              <Badge tone="accent">{decisionLabel(item.Decision, item.ScoreReport)}</Badge>
              <span className="ml-2 break-all">{item.SourcePath}</span>
            </summary>
            <PathLine label="目标路径" path={item.TargetPath ?? '尚未生成'} />
            {item.CandidateMatches?.map((m, index) => <p key={index} className="text-xs">候选 · {m.title} {m.year}</p>)}
            <ScoreDiff decision={item.ScoreReport} />
          </details>
        ))}
      </DialogContent>
    </Dialog>
  )
}

function Target({ libraries, target, change }: {
  libraries: Library[]; target: ArchiveCategoryTarget; change: (v: ArchiveCategoryTarget) => void
}) {
  const list = useId()
  const selected = libraries.find(l => +l.Id === target.library_id)
  return (
    <>
      <Field label="目标媒体库">
        <Select aria-label="目标媒体库" value={selected?.Id ?? ''} options={libraries.map(l => ({ label: l.Name, value: l.Id }))}
          onValueChange={id => change({ library_id: +id, dest_root: libraries.find(l => l.Id === id)?.Locations[0] ?? '' })} />
      </Field>
      <Field label="入库根目录">
        <Input required pattern="/.*" aria-label="入库根目录" list={list} value={target.dest_root}
          onChange={e => change({ ...target, dest_root: e.target.value })} />
        <datalist id={list}>{selected?.Locations.map(path => <option key={path} value={path} />)}</datalist>
      </Field>
    </>
  )
}

const policyNames = {
  replaced_old_disposal: '洗版淘汰的旧版',
  lower_quality_source_disposal: '低分或手动丢弃的新文件',
  hard_reject_source_disposal: '硬拒收的新文件',
} as const

function Disposal({ value, change }: { value: ArchiveDisposalConfig; change: (v: ArchiveDisposalConfig) => void }) {
  return (
    <SectionCard title="文件处置" bodyClassName="space-y-3">
      <p className="text-xs text-ink-muted">回收目录须与源目录位于同一后端，且不能与源目录、媒体库重叠。超过保留天数后将清理。</p>
      {(Object.keys(policyNames) as Array<keyof ArchiveDisposalConfig>).map(key => {
        const policy = value[key]
        const recycle = typeof policy === 'object' ? policy.recycle_dir : null
        const update = (next: ArchiveSourceDisposalPolicy) => {
          if (key === 'replaced_old_disposal' && next === 'keep_in_place') return
          change({ ...value, [key]: next })
        }
        const options = [{ label: '移入回收目录', value: 'recycle_dir' }, { label: '永久删除', value: 'delete' }]
        if (key !== 'replaced_old_disposal') options.push({ label: '保留原位', value: 'keep_in_place' })
        return (
          <div key={key} className="grid gap-3 sm:grid-cols-[1.4fr_2fr_1fr]">
            <Field label={policyNames[key]}>
              <Select aria-label={policyNames[key]} options={options} value={typeof policy === 'string' ? policy : 'recycle_dir'}
                onValueChange={v => update(v === 'delete' || v === 'keep_in_place' ? v : { recycle_dir: { path: '', retention_days: 30 } })} />
            </Field>
            {recycle && <>
              <Field label="回收目录">
                <Input required pattern="/.+" aria-label={policyNames[key] + '回收目录'} value={recycle.path} placeholder="/archive/recycle"
                  onChange={e => update({ recycle_dir: { ...recycle, path: e.target.value } })} />
              </Field>
              <NumberField label="保留天数" min={1} max={4294967295} value={recycle.retention_days}
                change={retention_days => update({ recycle_dir: { ...recycle, retention_days } })} />
            </>}
          </div>
        )
      })}
      {Object.values(value).includes('delete') && <AlertBanner>永久删除会直接移除对应文件，无法从回收目录找回。</AlertBanner>}
    </SectionCard>
  )
}

function TaskEditor({ task, options, prefixes, close, reload }: {
  task?: ArchiveTask; options: TaskOptions; prefixes: string[] | null; close: () => void; reload: () => void
}) {
  const { toast } = useFeedback()
  const [draft, set] = useState(() => task ? taskRequest(task) : newTask())
  const [mapping, setMapping] = useState(() => Object.entries(draft.CategoryLibraryMap))
  const [stabilityEdited, setStabilityEdited] = useState(!!task)
  const [revoke, setRevoke] = useState(false)
  const [secret, setSecret] = useState('')
  const patch = (v: Partial<UpsertArchiveTaskRequest>) => set({ ...draft, ...v })
  const { libraries, naming, profiles } = options
  const { FilterConfig: filter, WashConfig: wash } = draft
  const patchFilter = (v: Partial<typeof filter>) => patch({ FilterConfig: { ...filter, ...v } })
  const patchWash = (v: Partial<typeof wash>) => patch({ WashConfig: { ...wash, ...v } })
  const categories = naming.find(r => r.Id === draft.NamingRuleId)?.Config.categories
  const names = [...new Set([...(categories?.movie ?? []), ...(categories?.tv ?? [])].map(r => r.name))]
  const route = archiveRoute(draft.SourcePath, prefixes)
  const error = validateTaskLimits(wash.tie_band, wash.upgrade_margin, filter.fallback_poll_interval_secs)
    || (mapping.some(([key]) => !names.includes(key)) ? '请为每个映射选择有效分类' : '')
    || (new Set(mapping.map(([key]) => key)).size !== mapping.length ? '分类映射不可重复' : '')

  async function save() {
    if (!draft.Name.trim() || !draft.NamingRuleId) throw new Error('请填写任务名称并选择命名规则')
    if ([draft.DefaultLibraryId, ...mapping.map(([, t]) => t.library_id)].some(id => !libraries.some(l => +l.Id === id))) {
      throw new Error('请为所有目标选择有效媒体库')
    }
    const request: UpsertArchiveTaskRequest = { ...draft, CategoryLibraryMap: Object.fromEntries(mapping) }
    if (revoke) request.WebhookSecret = ''
    else if (secret) request.WebhookSecret = secret
    if (task) await api.archive.tasks.update(task.Id, request)
    else await api.archive.tasks.create(request)
    toast.success('归档任务已保存')
    reload()
  }

  return (
    <Editor title={task ? '编辑归档任务' : '新建归档任务'} close={close} save={save} disabled={!!error}>
      <div className="grid gap-3 sm:grid-cols-2">
        <Field label="任务名称"><Input required aria-label="任务名称" value={draft.Name} onChange={e => patch({ Name: e.target.value })} /></Field>
        <SwitchRow label="启用自动归档" checked={draft.Enabled} onCheckedChange={Enabled => patch({ Enabled })} />
        <Field label="待整理源目录">
          <Input required aria-label="待整理源目录" pattern="/.+" value={draft.SourcePath} placeholder="/downloads/complete" onChange={e => {
            const SourcePath = e.target.value
            const stability = archiveRoute(SourcePath, prefixes) === 'CloudDrive2' ? 30 : 15
            patch({ SourcePath, FilterConfig: stabilityEdited ? filter : { ...filter, stability_window_secs: stability } })
          }} />
          <Badge>{route}</Badge>
        </Field>
        <Field label="命名规则">
          <Select aria-label="命名规则" value={draft.NamingRuleId} options={naming.map(r => ({ value: r.Id, label: r.Name }))}
            onValueChange={NamingRuleId => patch({ NamingRuleId })} />
        </Field>
        <Target libraries={libraries} target={{ library_id: draft.DefaultLibraryId, dest_root: draft.DefaultDestRoot }}
          change={v => patch({ DefaultLibraryId: v.library_id, DefaultDestRoot: v.dest_root })} />
        {(['MovieProfileId', 'TvProfileId'] as const).map(key => {
          const label = key === 'MovieProfileId' ? '电影质量方案' : '剧集质量方案'
          return <Field key={key} label={label}>
            <Select aria-label={label} options={[{ value: '', label: '系统默认' }, ...profiles.map(p => ({ value: p.Id, label: p.Name }))]}
              value={draft[key] ?? ''} onValueChange={v => patch({ [key]: v || null })} />
          </Field>
        })}
      </div>
      <SectionCard title="分类映射" action={<Button size="sm" disabled={!names.length} onClick={() =>
        setMapping([...mapping, ['', { library_id: 0, dest_root: '' }]])}>添加映射</Button>} bodyClassName="space-y-3">
        {!mapping.length && <p className="text-xs text-ink-muted">未映射的分类使用默认媒体库和入库根目录。</p>}
        {mapping.map(([name, target], i) => (
          <div key={i} className="grid items-end gap-2 sm:grid-cols-[1fr_1fr_1.4fr_auto]">
            <Field label="分类"><Select aria-label="分类" options={names.map(v => ({ label: v, value: v }))} value={name}
              onValueChange={v => setMapping(replaceAt(mapping, i, [v, target]))} /></Field>
            <Target libraries={libraries} target={target} change={v => setMapping(replaceAt(mapping, i, [name, v]))} />
            <DeleteIconButton title="移除映射" onClick={() => setMapping(mapping.filter((_, n) => i !== n))} />
          </div>
        ))}
      </SectionCard>
      <SectionCard title="发现与过滤" bodyClassName="space-y-3">
        <SwitchRow label="定时兜底刷新" hint="只刷新待整理目录，关闭后仅依赖实时事件。"
          checked={filter.fallback_poll_enabled} onCheckedChange={fallback_poll_enabled => patchFilter({ fallback_poll_enabled })} />
        <div className="grid gap-3 sm:grid-cols-2 lg:grid-cols-4">
          <NumberField label="刷新间隔（秒）" min={60} max={86400} value={filter.fallback_poll_interval_secs}
            change={fallback_poll_interval_secs => patchFilter({ fallback_poll_interval_secs })} />
          <NumberField label="稳定窗口（秒）" min={5} max={600} value={filter.stability_window_secs}
            change={stability_window_secs => { setStabilityEdited(true); patchFilter({ stability_window_secs }) }} />
          <NumberField label="最小体积（MB）" max={102400} value={filter.min_filesize_mb} change={min_filesize_mb => patchFilter({ min_filesize_mb })} />
          <Choice label="原盘策略" options={{ ignore: '忽略', needs_confirmation: '待确认' }}
            value={filter.disc_policy} change={disc_policy => patchFilter({ disc_policy })} />
        </div>
        <SwitchRow label="同步伴生字幕" checked={filter.sync_sidecar_subtitles} onCheckedChange={sync_sidecar_subtitles => patchFilter({ sync_sidecar_subtitles })} />
        <SwitchRow label="清理源目录下的空子目录" checked={filter.cleanup_empty_source_dirs} onCheckedChange={cleanup_empty_source_dirs => patchFilter({ cleanup_empty_source_dirs })} />
        <details><summary className="cursor-pointer text-sm">忽略词 · {filter.ignore_keywords.length}</summary>
          <StringListInput label="忽略词" values={filter.ignore_keywords} onChange={ignore_keywords => patchFilter({ ignore_keywords })} />
        </details>
      </SectionCard>
      <SectionCard title="洗版决策" bodyClassName="grid gap-3 sm:grid-cols-2 lg:grid-cols-3">
        <Choice label="洗版模式" value={wash.wash_mode} change={wash_mode => patchWash({ wash_mode })}
          options={{ meta_weight: '质量加权', size_only: '仅比较体积', keep_all: '保留全部', skip_existing: '已有则跳过' }} />
        <NumberField label="平局区间" value={wash.tie_band} decimal max={100} change={tie_band => patchWash({ tie_band })} />
        <NumberField label="升级门槛" value={wash.upgrade_margin} decimal max={100} change={upgrade_margin => patchWash({ upgrade_margin })} />
        <Choice label="识别策略" value={wash.identity_policy} change={identity_policy => patchWash({ identity_policy })}
          options={{ unique_strong_match: '允许唯一强匹配', verified_only: '仅已验证 ID' }} />
        <Choice label="同名策略" value={wash.same_name_policy} change={same_name_policy => patchWash({ same_name_policy })}
          options={{ disambiguate: '自动追加后缀', needs_confirmation: '待确认' }} />
      </SectionCard>
      <Disposal value={draft.DisposalConfig} change={DisposalConfig => patch({ DisposalConfig })} />
      <SectionCard title={'Webhook 密钥 · ' + (task?.HasWebhookSecret ? '已设置' : '未设置')}>
        <Field hint="外部 POST 使用 X-Linlang-Archive-Secret 请求头和 Paths 相对路径列表。留空保留原密钥。">
          <Input type="password" autoComplete="new-password" aria-label="Webhook 密钥" placeholder="输入新密钥" value={secret}
            disabled={revoke} onChange={e => setSecret(e.target.value)} />
        </Field>
        {task?.HasWebhookSecret && <SwitchRow danger label="撤销现有密钥" checked={revoke} onCheckedChange={setRevoke} />}
      </SectionCard>
      {error && <AlertBanner>{error}</AlertBanner>}
    </Editor>
  )
}

export function TasksTab({ revision }: { revision: number }) {
  const tasks = useQuery(api.archive.tasks.list, revision)
  const options = useQuery(loadOptions, revision)
  const routes = useQuery(loadRoutes, revision)
  const { toast, confirmDelete } = useFeedback()
  const { pendingIds, begin, finish } = usePendingIds()
  const { refresh } = useContext(ReviewCount)
  const [editing, setEditing] = useState<ArchiveTask | 'new'>()
  const [preview, setPreview] = useState<ArchiveTask>()
  const prefixes = routes.data?.prefixes ?? null
  const library = (id: number) => options.data?.libraries.find(l => +l.Id === id)?.Name ?? '#' + id
  const ready = !!options.data?.naming.length && !!options.data.libraries.length

  async function operate(task: ArchiveTask, enabled?: boolean) {
    if (!begin(task.Id)) return
    try {
      if (enabled === undefined) {
        const result = await api.archive.run(task.Id)
        toast.success(`已发现 ${result.DiscoveredCount} 个文件`)
        refresh()
      } else {
        const current = await api.archive.tasks.get(task.Id)
        if (current.UpdatedAt !== task.UpdatedAt) {
          tasks.reload()
          throw new Error('任务已被修改，请核对最新配置后再操作')
        }
        await api.archive.tasks.update(task.Id, { ...taskRequest(current), Enabled: enabled })
        toast.success(enabled ? '任务已启用' : '任务已停用')
      }
      tasks.reload()
    } catch (error) {
      toast.exception(error, '任务操作失败')
    } finally {
      finish(task.Id)
    }
  }

  return (
    <div className="space-y-4">
      <div className="flex items-center justify-between gap-2">
        <p className="text-sm text-ink-muted">启用后自动监听本地文件变化或 CloudDrive2 推送。停用后仍可手动运行。</p>
        <Button variant="primary" disabled={!ready} onClick={() => setEditing('new')}><Plus className="size-4" />新建任务</Button>
      </div>
      {options.status}
      {options.data && !ready && <AlertBanner tone="info">
        {!options.data.libraries.length && '请先创建带有物理路径的电影、剧集或混合媒体库。'}
        {!options.data.naming.length && '请先在「命名、分类与纠偏」中创建命名规则。'}
      </AlertBanner>}
      {routes.status}
      {tasks.status}
      {tasks.data?.length === 0 && <Card><EmptyState icon={<FolderInput />} title="还没有归档任务" /></Card>}
      {tasks.data?.map(task => {
        const busy = pendingIds.has(task.Id)
        const route = archiveRoute(task.SourcePath, prefixes)
        const filter = task.FilterConfig
        const url = new URL(api.archive.triggerPath(task.Id), window.location.origin).href
        return (
          <Card key={task.Id} className="space-y-4 p-4 sm:p-5">
            <div className="flex flex-wrap items-center gap-2">
              <h2 className="break-all font-semibold">{task.Name}</h2>
              <Badge tone={route === 'CloudDrive2' ? 'accent' : 'neutral'}>{route}</Badge>
              {route === 'CloudDrive2' && <Badge>PushMessage · {routes.data?.push}</Badge>}
              <div className="ml-auto flex items-center gap-2 text-xs">
                {task.Enabled ? '已启用' : '已停用'}
                <Switch aria-label={'启用 ' + task.Name} checked={task.Enabled} disabled={busy} onCheckedChange={v => void operate(task, v)} />
              </div>
            </div>
            <div className="space-y-1 rounded-lg bg-subtle p-3">
              <PathLine label="待整理" path={task.SourcePath} />
              <PathLine label={'默认 · ' + library(task.DefaultLibraryId)} path={task.DefaultDestRoot} />
              {Object.entries(task.CategoryLibraryMap).map(([category, t]) => (
                <PathLine key={category} label={category + ' · ' + library(t.library_id)} path={t.dest_root} />
              ))}
            </div>
            <div className="flex flex-wrap items-center gap-2 text-xs text-ink-muted">
              <Badge>{filter.fallback_poll_enabled ? `兜底刷新 · ${filter.fallback_poll_interval_secs} 秒` : '仅实时事件'}</Badge>
              <Badge tone={task.HasWebhookSecret ? 'success' : 'neutral'}>Webhook 密钥{task.HasWebhookSecret ? '已设置' : '未设置'}</Badge>
              <Button variant="link" size="sm" title={url} onClick={() => void copyText(url)
                .then(() => toast.success('触发地址已复制')).catch(e => toast.exception(e, '复制失败'))}>
                <Copy className="size-3.5" />复制触发地址
              </Button>
            </div>
            <div className="flex flex-wrap items-center gap-2 border-t border-line pt-3">
              <span className="mr-auto text-xs text-ink-faint">上次运行 · {formatDateTime(task.LastRunAt, '尚未运行')}</span>
              <Button size="sm" disabled={busy} onClick={() => setPreview(task)}><Eye className="size-4" />干跑预览</Button>
              <Button size="sm" variant="primary" disabled={busy} onClick={() => void operate(task)}><Play className="size-4" />立即运行</Button>
              <Button size="sm" disabled={busy || !options.data} onClick={() => setEditing(task)}><Pencil className="size-3.5" />编辑</Button>
              <DeleteIconButton title="删除任务" disabled={busy} onClick={() => void confirmDelete({
                title: '删除任务「' + task.Name + '」？', description: '历史记录会保留。还有未结算作业时无法删除。',
                remove: () => api.archive.tasks.remove(task.Id), onSuccess: tasks.reload,
              })} />
            </div>
          </Card>
        )
      })}
      {editing && options.data && <TaskEditor task={editing === 'new' ? undefined : editing} options={options.data}
        prefixes={prefixes} close={() => setEditing(undefined)} reload={tasks.reload} />}
      {preview && <DryRunDrawer task={preview} close={() => setPreview(undefined)} />}
    </div>
  )
}
