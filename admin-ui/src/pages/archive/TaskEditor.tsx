import { useId, useState } from 'react'
import { api, type ArchiveCategoryTarget, type ArchiveDisposalConfig, type ArchiveSourceDisposalPolicy,
  type ArchiveTask, type Library, type UpsertArchiveTaskRequest } from '../../api'
import { useFeedback } from '../../components/Feedback'
import { StringListInput } from '../../components/StringListInput'
import { Button, DeleteIconButton } from '../../components/ui/button'
import { Field, Input } from '../../components/ui/input'
import { AlertBanner, Badge, SectionCard } from '../../components/ui/primitives'
import { Select } from '../../components/ui/select'
import { SwitchRow } from '../../components/ui/switch'
import { archiveRoute, newTask, taskRequest, validateTaskLimits } from '../archiveLogic'
import { Choice, Editor, NumberField, replaceAt } from './shared'
import type { TaskOptions } from './TasksTab'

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

export function TaskEditor({ task, options, prefixes, close, reload }: {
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
