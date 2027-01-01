import { useCallback, useContext, useState } from 'react'
import { Copy, Eye, FolderInput, Pencil, Play, Plus } from 'lucide-react'
import { api, type ArchiveTask } from '../../api'
import { copyText } from '../../clipboard'
import { useFeedback } from '../../components/Feedback'
import { Button, DeleteIconButton } from '../../components/ui/button'
import { Dialog, DialogContent, DialogDescription, DialogHeader, DialogTitle } from '../../components/ui/dialog'
import { AlertBanner, Badge, Card, EmptyState } from '../../components/ui/primitives'
import { Switch } from '../../components/ui/switch'
import { formatDateTime } from '../../lib/format'
import { usePendingIds } from '../../lib/usePendingIds'
import { archiveRoute, decisionLabel, taskRequest } from '../archiveLogic'
import { ReviewCount } from './ReviewCount'
import { ScoreDiff } from './ScoreDiff'
import { PathLine, useQuery } from './shared'
import { TaskEditor } from './TaskEditor'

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

export type TaskOptions = Awaited<ReturnType<typeof loadOptions>>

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
