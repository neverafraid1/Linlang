import { useState, type ReactNode } from 'react'
import { FileSliders, Pencil, Plus } from 'lucide-react'
import { api, type ArchiveSymediaImportReport } from '../../api'
import { useFeedback } from '../../components/Feedback'
import { Button, DeleteIconButton } from '../../components/ui/button'
import { Card, EmptyState } from '../../components/ui/primitives'
import { formatDateTime } from '../../lib/format'
import { useQuery } from './shared'

type Document<T> = { Name: string; Config: T }
type Saved<T> = Document<T> & { Id: string; UpdatedAt: string }
type Client<T> = {
  list: (signal?: AbortSignal) => Promise<Saved<T>[]>
  update: (id: string, body: Document<T>) => Promise<Saved<T>>
  create: (body: Document<T>) => Promise<Saved<T>>
  remove: (id: string) => Promise<void>
}
export type EditProps<T> = { initial: Document<T>; close: () => void; save: (value: Document<T>) => Promise<void> }

export function Documents<T>({ label, client, revision, defaults, summary, editor, actions }: {
  label: string; client: Client<T>; revision: number
  defaults: (report: ArchiveSymediaImportReport) => Document<T>
  summary: (config: T) => ReactNode
  editor: (props: EditProps<T>) => ReactNode
  actions?: (reload: () => void) => ReactNode
}) {
  const { toast, confirmDelete } = useFeedback()
  const { data, status, reload } = useQuery(client.list, revision)
  const [editing, setEditing] = useState<Document<T> & { Id?: string }>()
  const [busy, setBusy] = useState(false)
  async function create() {
    setBusy(true)
    try {
      setEditing(defaults(await api.archive.importSymedia({})))
    } catch (e) {
      toast.exception(e, '读取默认规则失败')
    } finally {
      setBusy(false)
    }
  }
  return (
    <div className="space-y-4">
      <div className="flex flex-wrap justify-end gap-2">
        {actions?.(reload)}
        <Button variant="primary" disabled={busy} onClick={() => void create()}><Plus className="size-4" />新建{label}</Button>
      </div>
      {status}
      {data?.length === 0 && <Card><EmptyState icon={<FileSliders />} title={'尚未创建' + label} /></Card>}
      {data?.map(row => (
        <Card key={row.Id} className="flex flex-wrap items-center gap-2 p-4">
          <div className="mr-auto min-w-0 space-y-2">
            <div className="flex flex-wrap items-baseline gap-2">
              <strong className="break-all text-sm">{row.Name}</strong>
              <span className="text-xs text-ink-faint">{formatDateTime(row.UpdatedAt)} 更新</span>
            </div>
            <div className="flex flex-wrap gap-2 text-xs text-ink-muted">{summary(row.Config)}</div>
          </div>
          <Button size="sm" disabled={busy} onClick={() => setEditing(row)}><Pencil className="size-3.5" />编辑</Button>
          <DeleteIconButton title={'删除' + label} disabled={busy} onClick={() => void confirmDelete({
            title: '删除「' + row.Name + '」？', description: '被归档任务引用的配置无法删除。',
            remove: () => client.remove(row.Id), onSuccess: reload,
          })} />
        </Card>
      ))}
      {editing && editor({
        initial: editing, close: () => setEditing(undefined),
        save: async ({ Name, Config }) => {
          if (!Name.trim()) throw new Error('请填写名称')
          if (editing.Id) await client.update(editing.Id, { Name, Config })
          else await client.create({ Name, Config })
          toast.success(label + '已保存')
          reload()
        },
      })}
    </div>
  )
}
