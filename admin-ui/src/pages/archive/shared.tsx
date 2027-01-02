import { useCallback, useEffect, useRef, useState, type ReactNode } from 'react'
import { ArrowDown, ArrowUp, FileSliders, Inbox, Pencil, Plus, Trash2 } from 'lucide-react'
import { api, type ArchiveJob, type ArchiveJobStatus, type ArchiveSymediaImportReport } from '../../api'
import { useFeedback } from '../../components/Feedback'
import { Button, DeleteIconButton } from '../../components/ui/button'
import { Dialog, DialogContent, DialogFooter, DialogHeader, DialogTitle } from '../../components/ui/dialog'
import { Field, Input } from '../../components/ui/input'
import { AlertBanner, Badge, Card, EmptyState, LoadingState, Pagination } from '../../components/ui/primitives'
import { Select } from '../../components/ui/select'
import { formatDateTime } from '../../lib/format'
import { invalidFormMessage, revealInvalidFormControl, type InvalidFormControlElement } from './formValidation'

export function useQuery<T>(read: (signal: AbortSignal) => Promise<T>, revision: number) {
  const [attempt, setAttempt] = useState(0)
  const [state, setState] = useState<{ data?: T; error?: string }>({})
  useEffect(() => {
    const controller = new AbortController()
    const { signal } = controller
    setState({})
    void read(signal).then(data => {
      if (!signal.aborted) setState({ data })
    }).catch(error => {
      if (!signal.aborted) setState({ error: error instanceof Error ? error.message : '读取失败' })
    })
    return () => controller.abort()
  }, [read, revision, attempt])
  const reload = () => setAttempt(n => n + 1)
  const status = state.error ? <AlertBanner action={<Button size="sm" onClick={reload}>重试</Button>}>{state.error}</AlertBanner>
    : state.data === undefined ? <LoadingState /> : null
  return { data: state.data, status, reload }
}

export function Editor({ title, children, close, save, submit = '保存', disabled, danger, compact }: {
  title: string
  children: ReactNode
  close: () => void
  save: () => Promise<void>
  submit?: string
  disabled?: boolean
  danger?: boolean
  compact?: boolean
}) {
  const { toast } = useFeedback()
  const [busy, setBusy] = useState(false)
  const [validationError, setValidationError] = useState('')
  const invalidBatchRef = useRef<{ control: InvalidFormControlElement; opened: boolean; label: string } | null>(null)
  return (
    <Dialog open onOpenChange={open => { if (!open && !busy) close() }}>
      <DialogContent closeDisabled={busy} className={compact ? '' : 'w-[min(960px,calc(100vw-24px))] p-4 sm:p-6'}>
        <DialogHeader><DialogTitle>{title}</DialogTitle></DialogHeader>
        <form
          onInputCapture={() => { if (validationError) setValidationError('') }}
          onChangeCapture={() => { if (validationError) setValidationError('') }}
          onInvalidCapture={event => {
            const info = revealInvalidFormControl(event.target, event.currentTarget)
            if (!info.control) return
            if (!invalidBatchRef.current) {
              const first = { control: info.control, opened: info.openedDetails > 0, label: info.label }
              invalidBatchRef.current = first
              setValidationError(invalidFormMessage(first.label, info.openedDetails))
              queueMicrotask(() => {
                const pending = invalidBatchRef.current
                invalidBatchRef.current = null
                if (!pending) return
                pending.control.focus?.()
                pending.control.scrollIntoView?.({ block: 'nearest' })
              })
            } else if (info.openedDetails > 0 && !invalidBatchRef.current.opened) {
              invalidBatchRef.current.opened = true
              setValidationError(invalidFormMessage(invalidBatchRef.current.label, info.openedDetails))
            }
          }}
          onSubmit={async event => {
            event.preventDefault()
            setValidationError('')
            if (busy || disabled) return
            setBusy(true)
            try {
              await save()
              close()
            } catch (error) {
              toast.exception(error, '操作失败')
            } finally {
              setBusy(false)
            }
          }}
        >
          <fieldset disabled={busy} className="min-w-0 space-y-4">{children}</fieldset>
          <div className="sticky -bottom-4 z-10 mt-6 space-y-3 border-t border-line bg-surface py-4 sm:-bottom-6">
            {validationError && <AlertBanner tone="error" className="mb-0">{validationError}</AlertBanner>}
            <DialogFooter className="mt-0">
              <Button onClick={close} disabled={busy}>取消</Button>
              <Button variant={danger ? 'danger' : 'primary'} type="submit" disabled={busy || disabled}>
                {busy ? '提交中…' : submit}
              </Button>
            </DialogFooter>
          </div>
        </form>
      </DialogContent>
    </Dialog>
  )
}

export function NumberField({ label, value, change, min = 0, max, decimal, disabled }: {
  label: string; value: number; change: (v: number) => void
  min?: number; max?: number; decimal?: boolean; disabled?: boolean
}) {
  return (
    <Field label={label} className="min-w-0">
      <Input aria-label={label} type="number" value={Number.isFinite(value) ? value : ''}
        step={decimal ? 'any' : 1} min={min} max={max} required disabled={disabled}
        onChange={event => change(event.target.valueAsNumber)} />
    </Field>
  )
}

export function Choice<T extends string>({ label, value, options, change }: {
  label: string; value: T; options: Record<T, string>; change: (value: T) => void
}) {
  return (
    <Field label={label} className="min-w-0">
      <Select aria-label={label} value={value} options={Object.keys(options).map(key => ({ value: key, label: options[key as T] }))}
        onValueChange={next => change(next as T)} />
    </Field>
  )
}

export function replaceAt<T>(list: T[], index: number, value: T) {
  return list.map((item, i) => i === index ? value : item)
}

export function RowActions<T>({ rows, index, change, fixedLast, keepOne }: {
  rows: T[]; index: number; change: (rows: T[]) => void; fixedLast?: boolean; keepOne?: boolean
}) {
  const last = rows.length - (fixedLast ? 2 : 1)
  if (index > last) return null
  function move(by: number) {
    const next = rows.slice()
    const [entry] = next.splice(index, 1)
    next.splice(index + by, 0, entry)
    change(next)
  }
  return (
    <div className="flex shrink-0">
      <Button size="icon-sm" variant="ghost" aria-label="上移" disabled={!index} onClick={() => move(-1)}><ArrowUp className="size-4" /></Button>
      <Button size="icon-sm" variant="ghost" aria-label="下移" disabled={index === last} onClick={() => move(1)}><ArrowDown className="size-4" /></Button>
      <Button size="icon-sm" variant="ghost" aria-label="移除" className="hover:text-danger" disabled={keepOne && rows.length === 1}
        onClick={() => change(rows.filter((_, i) => i !== index))}><Trash2 className="size-4" /></Button>
    </div>
  )
}

export function PathLine({ label, path }: { label: string; path: string }) {
  return (
    <div className="flex min-w-0 gap-2 text-xs leading-5">
      <span className="max-w-[40%] shrink-0 break-all text-ink-faint">{label}</span>
      <code className="select-all whitespace-pre-wrap break-all text-ink-muted">{path}</code>
    </div>
  )
}

export function JobList({ status, revision, children }: {
  status?: ArchiveJobStatus; revision: number; children: (job: ArchiveJob, reload: () => void) => ReactNode
}) {
  const [page, setPage] = useState(0)
  const limit = status === 'needs_confirmation' ? 5 : 20
  const read = useCallback((signal: AbortSignal) =>
    api.archive.jobs({ Status: status, Limit: limit, Offset: page * limit }, signal), [status, limit, page])
  const query = useQuery(read, revision)
  const total = query.data?.TotalRecordCount
  const pages = Math.ceil((total ?? 0) / limit)
  useEffect(() => {
    if (total !== undefined && page >= pages && page > 0) setPage(Math.max(0, pages - 1))
  }, [total, page, pages])
  if (!query.data) return query.status
  if (!total) return <Card><EmptyState icon={<Inbox />} title={status === 'needs_confirmation' ? '暂无待确认文件' : '没有匹配的归档记录'} /></Card>
  const pager = <Pagination page={page} totalPages={pages} total={total} onChange={setPage} />
  return <div className="space-y-3">
    {pages > 1 ? pager : <Badge>共 {total} 项</Badge>}
    {query.data.Items.map(job => <Card key={job.Id} className="space-y-3 p-4">{children(job, query.reload)}</Card>)}
    {pager}
  </div>
}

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
