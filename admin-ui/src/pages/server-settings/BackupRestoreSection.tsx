import type { useBackupMonitor } from '../useBackupMonitor'
import { useState, type ChangeEvent } from 'react'
import { Download, HardDrive, Upload } from 'lucide-react'
import { api } from '../../api'
import { useFeedback } from '../../components/Feedback'
import { Button } from '../../components/ui/button'
import { Badge, SectionCard } from '../../components/ui/primitives'
import { formatBytes } from '../../lib/format'
import { cn } from '../../lib/utils'

export function BackupRestoreSection({ monitor }: { monitor: ReturnType<typeof useBackupMonitor> }) {
  const { toast, confirm } = useFeedback()
  const { backups, busy: backupBusy } = monitor
  const [downloadingBackup, setDownloadingBackup] = useState<string | null>(null)

  async function createBackup() {
    try {
      if (await monitor.submit(api.startBackup)) toast.info('已开始创建备份')
    } catch (reason) {
      toast.exception(reason, '无法创建备份')
    }
  }

  async function handleDownloadBackup(name: string) {
    if (downloadingBackup !== null) return
    setDownloadingBackup(name)
    try {
      await api.downloadBackup(name)
    } catch (reason) {
      toast.exception(reason, '下载失败')
    } finally {
      setDownloadingBackup(null)
    }
  }

  async function uploadBackup(event: ChangeEvent<HTMLInputElement>) {
    const file = event.target.files?.[0]
    event.target.value = ''
    if (!file) return
    try {
      if (await monitor.submit(async () => { await api.uploadBackup(file) })) toast.success('备份已上传')
    } catch (reason) {
      toast.exception(reason, '上传失败')
    }
  }

  async function restoreBackup(name: string) {
    const ok = await confirm({
      title: '恢复备份',
      description: '将覆盖数据库、配置、缓存和图片。备份中如有托管字幕或自定义字体，也会覆盖对应目录。媒体文件不受影响，完成后自动重启。',
      confirmLabel: '开始恢复',
      danger: true,
    })
    if (!ok) return
    try {
      if (await monitor.submit(() => api.restoreBackup(name), name)) {
        toast.info('已开始恢复，完成后将自动重启')
      }
    } catch (reason) {
      toast.exception(reason, '恢复失败')
    }
  }

  return (
    <>
      <SectionCard
        title="备份与恢复"
        icon={<HardDrive className="h-4 w-4" />}
        action={
          backups?.Status.Running ? <Badge tone="warning">处理中</Badge> : undefined
        }
      >
        <p className="mb-4 text-xs text-ink-muted">
          备份包含数据库、配置、缓存、图片、托管字幕和自定义字体，不含媒体库中的视频文件。
        </p>
        <div className="flex flex-wrap gap-2">
          <Button
            variant="primary"
            disabled={backupBusy || backups?.Status.Running}
            onClick={() => void createBackup()}
          >
            <HardDrive className="h-4 w-4" />
            {backupBusy || backups?.Status.Running ? '处理中...' : '创建备份'}
          </Button>
          <label
            className={cn(
              'inline-flex h-9 items-center gap-1.5 rounded-lg border border-line-strong bg-subtle px-3.5 text-[13px] font-medium text-ink transition-colors hover:bg-muted-bg cursor-pointer',
              (backupBusy || backups?.Status.Running) && 'opacity-45 pointer-events-none',
            )}
          >
            <Upload className="h-4 w-4" />
            上传备份
            <input
              type="file"
              accept=".tar.gz,application/gzip"
              hidden
              disabled={backupBusy || backups?.Status.Running}
              onChange={event => void uploadBackup(event)}
            />
          </label>
        </div>
        {backups?.Status.Message && (
          <div className="mt-4 rounded-lg bg-subtle px-3.5 py-2.5 text-xs text-ink-muted">
            {backups.Status.Message}
          </div>
        )}
      </SectionCard>

      <SectionCard title="可用备份" bodyClassName="p-0">
        {!backups?.Backups.length ? (
          <div className="px-5 py-8 text-center text-sm text-ink-muted">暂无备份</div>
        ) : (
          <div className="divide-y divide-line">
            {backups.Backups.map(backup => (
              <div key={backup.Name} className="flex flex-wrap items-center justify-between gap-3 px-5 py-3">
                <div className="min-w-0">
                  <div className="font-mono text-xs font-medium text-ink break-all">{backup.Name}</div>
                  <div className="mt-0.5 text-xs text-ink-faint tabular-nums">
                    {formatBytes(backup.Size, { binary: true })}
                  </div>
                </div>
                <div className="flex items-center gap-1.5">
                  <Button
                    variant="ghost"
                    size="sm"
                    disabled={downloadingBackup !== null || backupBusy || backups.Status.Running}
                    onClick={() => void handleDownloadBackup(backup.Name)}
                  >
                    <Download className="h-3.5 w-3.5" />
                    {downloadingBackup === backup.Name ? '下载中...' : '下载'}
                  </Button>
                  <Button
                    variant="danger-subtle"
                    size="sm"
                    disabled={backupBusy || backups.Status.Running}
                    onClick={() => void restoreBackup(backup.Name)}
                  >
                    恢复
                  </Button>
                </div>
              </div>
            ))}
          </div>
        )}
      </SectionCard>
    </>
  )
}
