import { useEffect, useState, type ReactNode } from 'react'
import { ArrowDown, ArrowUp, Trash2 } from 'lucide-react'
import { Button } from '../../components/ui/button'
import { Dialog, DialogContent, DialogFooter, DialogHeader, DialogTitle } from '../../components/ui/dialog'
import { Field, Input } from '../../components/ui/input'
import { AlertBanner, LoadingState } from '../../components/ui/primitives'
import { Select } from '../../components/ui/select'
import { useFeedback } from '../../components/Feedback'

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
  return (
    <Dialog open onOpenChange={open => { if (!open && !busy) close() }}>
      <DialogContent closeDisabled={busy} className={compact ? '' : 'w-[min(960px,calc(100vw-24px))] p-4 sm:p-6'}>
        <DialogHeader><DialogTitle>{title}</DialogTitle></DialogHeader>
        <form onSubmit={async event => {
          event.preventDefault()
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
        }}>
          <fieldset disabled={busy} className="min-w-0 space-y-4">{children}</fieldset>
          <DialogFooter className="sticky -bottom-4 z-10 border-t border-line bg-surface py-4 sm:-bottom-6">
            <Button onClick={close} disabled={busy}>取消</Button>
            <Button variant={danger ? 'danger' : 'primary'} type="submit" disabled={busy || disabled}>
              {busy ? '提交中…' : submit}
            </Button>
          </DialogFooter>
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
