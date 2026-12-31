import { useSearchParams } from 'react-router'
import { Cpu, Gauge, HardDrive, KeyRound, Network, Server, SlidersHorizontal } from 'lucide-react'
import { Button } from '../components/ui/button'
import { AlertBanner, LoadingState, PageHeader, SectionNav } from '../components/ui/primitives'
import { useServerSettingsDraft } from './server-settings/useServerSettingsDraft'
import { GeneralSection } from './server-settings/GeneralSection'
import { TranscodeSection } from './server-settings/TranscodeSection'
import { ScanProtectionSection } from './server-settings/ScanProtectionSection'
import { ProviderCredentialsSection } from './server-settings/ProviderCredentialsSection'
import { AdvancedSection } from './server-settings/AdvancedSection'
import { BackupRestoreSection } from './server-settings/BackupRestoreSection'

type SettingsSection = 'general' | 'transcode' | 'scan-network' | 'metadata' | 'advanced' | 'backup'

const SECTIONS: Array<{ id: SettingsSection; label: string; icon: typeof Server }> = [
  { id: 'general', label: '常规', icon: SlidersHorizontal },
  { id: 'transcode', label: '播放与转码', icon: Cpu },
  { id: 'scan-network', label: '扫描与网络', icon: Network },
  { id: 'metadata', label: '元数据与字幕', icon: KeyRound },
  { id: 'advanced', label: '高级设置', icon: Gauge },
  { id: 'backup', label: '备份与恢复', icon: HardDrive },
]

export default function ServerSettingsPage() {
  const [params, setParams] = useSearchParams()
  const section = SECTIONS.find(entry => entry.id === params.get('section'))?.id ?? 'general'
  function setSection(section: SettingsSection) {
    setParams({ section }, { replace: true })
  }
  const { editor, monitor, loading, load, error, saving, handleSave, canSave, validationErrors } =
    useServerSettingsDraft(section === 'backup')
  const backupFeedback = monitor.problem ? (
    <AlertBanner tone="error" action={
      monitor.canReconcile
        ? <Button onClick={monitor.reconcile}>核对并刷新配置</Button>
        : <Button onClick={monitor.recheck}>重新检查</Button>
    }>{monitor.problem}</AlertBanner>
  ) : monitor.notice ? <AlertBanner tone="info">{monitor.notice}</AlertBanner> : null

  if (!editor) return (
    <>
      {backupFeedback}
      {loading ? <LoadingState /> : (
        <AlertBanner tone="error" action={<Button onClick={() => void load()}>重试</Button>}>
          {error || '服务器设置不可用'}
        </AlertBanner>
      )}
    </>
  )

  return (
    <div>
      <PageHeader title="系统设置" />
      {backupFeedback}
      {error && <AlertBanner tone="error">{error}</AlertBanner>}
      {validationErrors.length > 0 && <AlertBanner tone="error">{validationErrors.join('；')}</AlertBanner>}

      <div className="grid grid-cols-1 lg:grid-cols-[200px_minmax(0,760px)] gap-6 items-start">
        <SectionNav items={SECTIONS} value={section} onChange={setSection} />

        <form onSubmit={handleSave} className="min-w-0">
          <fieldset disabled={saving || (section !== 'backup' && monitor.restoring)} className="space-y-4 min-w-0">
            {section === 'general' && <GeneralSection editor={editor} />}
            {section === 'transcode' && <TranscodeSection editor={editor} openAdvanced={() => setSection('advanced')} />}
            {section === 'scan-network' && <ScanProtectionSection editor={editor} />}
            {section === 'metadata' && <ProviderCredentialsSection editor={editor} />}
            {section === 'advanced' && <AdvancedSection editor={editor} />}
            {section === 'backup' && <BackupRestoreSection monitor={monitor} />}
            {section !== 'backup' && (
              <div className="sticky bottom-0 flex justify-end border-t border-line bg-canvas/90 py-3 backdrop-blur-sm">
                <Button type="submit" variant="primary" disabled={!canSave}>
                  {saving ? '保存中...' : '保存更改'}
                </Button>
              </div>
            )}
          </fieldset>
        </form>
      </div>
    </div>
  )
}
