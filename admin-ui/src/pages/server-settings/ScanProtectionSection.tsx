import { Network, ShieldAlert } from 'lucide-react'
import { Field, Input } from '../../components/ui/input'
import { SectionCard } from '../../components/ui/primitives'
import { SwitchRow } from '../../components/ui/switch'
import type { SettingsEditor } from './useServerSettingsDraft'
import { NumericSetting } from './NumericSetting'

export function ScanProtectionSection({ editor }: { editor: SettingsEditor }) {
  const { merged, update, numbers } = editor
  return (
    <>
      <SectionCard title="扫描防误删保护" icon={<ShieldAlert className="h-4 w-4" />}>
        <div className="grid grid-cols-1 sm:grid-cols-2 gap-4">
          <NumericSetting editor={editor} name="ScanDeleteProtectMinItems" />
          <NumericSetting editor={editor} name="ScanDeleteProtectMaxRatioPercent" />
        </div>
        {numbers.ratioDisabled && (
          <p role="alert" className="mt-2 text-sm text-danger">
            100% 将关闭按删除比例触发的保护。挂载异常时，扫描可能移除大量媒体条目。
          </p>
        )}
      </SectionCard>

      <SectionCard title="局域网发现" icon={<Network className="h-4 w-4" />}>
        <div className="space-y-4">
          <SwitchRow
            label="UDP 7359 自动发现"
            checked={merged.EnableLanDiscovery ?? true}
            onCheckedChange={value => update('EnableLanDiscovery', value)}
          />
          <Field label="自定义通告地址" hint="留空自动推导；Docker 桥接可填宿主机地址">
            <Input
              value={merged.LanDiscoveryAdvertiseUrl || ''}
              onChange={event => update('LanDiscoveryAdvertiseUrl', event.target.value)}
              placeholder="http://192.168.1.10:8096"
              className="font-mono text-xs"
            />
          </Field>
        </div>
      </SectionCard>
    </>
  )
}
