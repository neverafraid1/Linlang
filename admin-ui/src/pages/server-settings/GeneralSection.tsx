import { useEffect, useRef, useState } from 'react'
import { Check, Copy, Server } from 'lucide-react'
import { copyText } from '../../clipboard'
import { useFeedback } from '../../components/Feedback'
import { Button } from '../../components/ui/button'
import { Field, Input } from '../../components/ui/input'
import { SectionCard } from '../../components/ui/primitives'
import { Select } from '../../components/ui/select'
import { cn } from '../../lib/utils'
import type { SettingsEditor } from './useServerSettingsDraft'
import { NumericSetting } from './NumericSetting'
import { ServerControlSection } from './ServerControlSection'

function InfoRow({ label, value, mono, copyable }: {
  label: string
  value: string
  mono?: boolean
  copyable?: boolean
}) {
  const [copied, setCopied] = useState(false)
  const copyTimerRef = useRef<number | undefined>(undefined)
  const mountedRef = useRef(true)
  const { toast } = useFeedback()

  useEffect(() => {
    mountedRef.current = true
    return () => {
      mountedRef.current = false
      if (copyTimerRef.current !== undefined) {
        window.clearTimeout(copyTimerRef.current)
        copyTimerRef.current = undefined
      }
    }
  }, [])

  async function handleCopy() {
    try {
      await copyText(value)
      if (!mountedRef.current) return
      if (copyTimerRef.current !== undefined) {
        window.clearTimeout(copyTimerRef.current)
      }
      setCopied(true)
      toast.success('已复制')
      copyTimerRef.current = window.setTimeout(() => {
        copyTimerRef.current = undefined
        if (mountedRef.current) setCopied(false)
      }, 1500)
    } catch {
      toast.error('复制失败')
    }
  }

  return (
    <div className="flex flex-col sm:flex-row sm:items-center justify-between gap-1.5 sm:gap-4 border-b border-line py-2.5 last:border-b-0 text-[13px]">
      <span className="text-ink-muted shrink-0">{label}</span>
      <div className="flex items-center gap-2 min-w-0 sm:justify-end">
        <span className={cn('text-ink font-medium break-all sm:text-right', mono && 'font-mono text-xs')}>
          {value}
        </span>
        {copyable && (
          <Button variant="ghost" size="icon-sm" title="复制" aria-label="复制" onClick={() => void handleCopy()}>
            {copied ? <Check className="h-3.5 w-3.5 text-success" /> : <Copy className="h-3.5 w-3.5" />}
          </Button>
        )}
      </div>
    </div>
  )
}

export function GeneralSection({ editor }: { editor: SettingsEditor }) {
  const { sysInfo, merged, saving, update } = editor
  return (
    <>
      <SectionCard title="服务器" icon={<Server className="h-4 w-4" />}>
        <div className="space-y-4">
          <Field label="服务器名称">
            <Input
              value={merged.ServerName || ''}
              onChange={event => update('ServerName', event.target.value)}
            />
          </Field>
          <div className="grid grid-cols-1 sm:grid-cols-2 gap-4">
            <Field label="日志级别">
              <Select
                value={merged.LogLevel || 'INFO'}
                onValueChange={value => update('LogLevel', value)}
                disabled={saving}
                options={[
                  { value: 'ERROR', label: 'ERROR' },
                  { value: 'WARN', label: 'WARN' },
                  { value: 'INFO', label: 'INFO' },
                  { value: 'DEBUG', label: 'DEBUG' },
                  { value: 'TRACE', label: 'TRACE' },
                ]}
              />
            </Field>
            <NumericSetting editor={editor} name="LogFileRetentionDays" />
          </div>
        </div>
      </SectionCard>

      <SectionCard title="运行信息">
        <InfoRow label="服务器 ID" value={sysInfo.Id || '-'} mono copyable />
        <InfoRow label="版本" value={sysInfo.Version || '-'} />
        <InfoRow label="操作系统" value={sysInfo.OperatingSystemDisplayName || sysInfo.OperatingSystem || '-'} />
        <InfoRow label="本地地址" value={sysInfo.LocalAddress || sysInfo.LocalAddresses?.[0] || '-'} mono />
      </SectionCard>

      {sysInfo.CanSelfRestart && <ServerControlSection />}
    </>
  )
}
