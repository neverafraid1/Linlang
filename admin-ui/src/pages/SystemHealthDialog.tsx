import { useState } from 'react'
import { Link } from 'react-router'
import { ArrowRight, Stethoscope } from 'lucide-react'
import { api } from '../api'
import { Button } from '../components/ui/button'
import { Dialog, DialogContent, DialogFooter, DialogHeader, DialogTitle } from '../components/ui/dialog'
import { AlertBanner, Badge, LoadingState } from '../components/ui/primitives'
import { healthAction, healthReport } from './systemHealth'

const statuses = {
  Error: { label: '异常', tone: 'danger' },
  Skipped: { label: '跳过', tone: 'neutral' },
  Ok: { label: '正常', tone: 'success' },
} as const

export default function SystemHealthDialog() {
  const [open, setOpen] = useState(false)
  const [checking, setChecking] = useState(false)
  const [report, setReport] = useState<ReturnType<typeof healthReport>>()
  const [error, setError] = useState('')

  async function check() {
    setOpen(true)
    if (checking) return
    setChecking(true)
    setError('')
    setReport(undefined)
    try {
      const { Items } = await api.getSystemHealth()
      setReport(healthReport(Items))
    } catch (reason) {
      setError(reason instanceof Error ? reason.message : '无法获取体检结果')
    } finally {
      setChecking(false)
    }
  }

  return (
    <>
      <Button size="sm" onClick={check} aria-haspopup="dialog">
        <Stethoscope className="h-3.5 w-3.5" />
        系统体检
      </Button>
      <Dialog open={open} onOpenChange={setOpen}>
        <DialogContent className="flex flex-col w-[min(640px,calc(100vw-32px))] p-5">
          <DialogHeader>
            <DialogTitle>系统体检</DialogTitle>
          </DialogHeader>
          {checking && <LoadingState label="正在检查服务与媒体库…" />}
          {error && <AlertBanner>{error}</AlertBanner>}
          {report && (
            <>
              <div role="status" className="mb-3 flex flex-wrap gap-2">
                {report.errors > 0 && <Badge tone="danger">{report.errors} 项异常</Badge>}
                <Badge tone="success">{report.passed} 项正常</Badge>
                {report.skipped > 0 && <Badge>{report.skipped} 项跳过</Badge>}
              </div>
              <ul className="min-h-0 overflow-y-auto divide-y divide-line border-y border-line">
                {report.items.map((item, index) => {
                  const status = statuses[item.Status]
                  const action = healthAction(item)
                  return (
                    <li key={index} className="flex items-start gap-3 py-3">
                      <Badge className="shrink-0 mt-0.5" tone={status.tone}>{status.label}</Badge>
                      <div className="min-w-0 flex-1 space-y-1 break-words">
                        <div className="text-sm font-medium">
                          {item.Name}
                          {item.Kind === 'SmartCollection' && item.Id && (
                            <span className="ml-2 text-xs font-normal text-ink-faint">合集 #{item.Id}</span>
                          )}
                        </div>
                        <p className="text-xs leading-relaxed text-ink-muted">{item.Message}</p>
                        {action && (
                          <Link to={action.to} className="inline-flex items-center gap-1 text-xs text-accent hover:underline">
                            {action.label}<ArrowRight className="h-3 w-3" />
                          </Link>
                        )}
                      </div>
                    </li>
                  )
                })}
              </ul>
            </>
          )}
          <DialogFooter className="mt-4">
            <Button size="sm" onClick={() => setOpen(false)}>关闭</Button>
            <Button size="sm" variant="primary" disabled={checking} onClick={check}>重新检查</Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>
    </>
  )
}
