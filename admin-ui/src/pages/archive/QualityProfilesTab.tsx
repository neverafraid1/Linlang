import { useState } from 'react'
import { Import } from 'lucide-react'
import { api, type ArchiveHardRejectRule, type ArchiveQualityProfileConfig, type ArchiveWeightedDimension } from '../../api'
import { Button, DeleteIconButton } from '../../components/ui/button'
import { Field, Input } from '../../components/ui/input'
import { Badge, SectionCard } from '../../components/ui/primitives'
import { Select } from '../../components/ui/select'
import { SwitchRow } from '../../components/ui/switch'
import { dimensionLabels, profilePreset, singleBucket } from '../archiveLogic'
import { Documents, type EditProps } from './Documents'
import { Editor, NumberField, replaceAt, RowActions } from './shared'
import { SymediaImport } from './SymediaImport'

function Dimension({ value, change }: { value: ArchiveWeightedDimension; change: (v: ArchiveWeightedDimension) => void }) {
  const { name, tiers, weight } = value
  const update = (items: typeof tiers) => change({ ...value, tiers: items })
  return (
    <div className="rounded-lg border border-line p-3">
      <div className="flex items-center gap-3">
        <div className="mr-auto min-w-0">
          <h3 className="text-sm font-semibold">{dimensionLabels[name] ?? name}</h3>
          <code className="text-xs text-ink-muted">{name}</code>
        </div>
        <div className="w-28">
          <NumberField label="权重" value={weight} decimal change={v => change({ ...value, weight: v })} />
        </div>
      </div>
      <details className="mt-2 space-y-2">
        <summary className="cursor-pointer text-xs text-accent">正则与分值 · {tiers.length} 个档位</summary>
        {tiers.map((tier, i) => (
          <div key={i} className="flex flex-wrap items-center gap-1">
            <Input className="min-w-24 flex-1 font-mono text-xs" required aria-label="档位正则" value={tier.pattern}
              onChange={e => update(replaceAt(tiers, i, { ...tier, pattern: e.target.value }))} />
            <Input aria-label="档位分值" className="w-20" required type="number" step="any"
              value={Number.isFinite(tier.score) ? tier.score : ''}
              onChange={e => update(replaceAt(tiers, i, { ...tier, score: e.target.valueAsNumber }))} />
            <RowActions rows={tiers} index={i} change={update} keepOne />
          </div>
        ))}
        <Button size="sm" onClick={() => update([...tiers, { pattern: '', score: 0 }])}>添加档位</Button>
      </details>
    </div>
  )
}

function HardReject({ rules, change }: { rules: ArchiveHardRejectRule[]; change: (rules: ArchiveHardRejectRule[]) => void }) {
  const scopes = [
    { value: 'tag', label: '文件名或发布组 · Filename' },
    { value: 'extension', label: '扩展名 · Extension' },
    ...Object.entries(dimensionLabels).map(([value, name]) => ({ value, label: value === 'release_group' ? '仅发布组 · ReleaseGroup' : name })),
  ]
  return (
    <SectionCard title="硬拒收规则" action={<Button size="sm" onClick={() => change([...rules, { tag: { pattern: '' } }])}>添加规则</Button>}
      bodyClassName="space-y-2">
      <p className="text-xs text-ink-muted">命中任一规则即按任务的硬拒收策略处置。文件名规则同时匹配发布组。扩展名填写不带点的字母或数字，其余使用 Rust 正则。</p>
      {rules.map((rule, i) => {
        const scope = 'tag' in rule ? 'tag' : 'extension' in rule ? 'extension' : rule.dimension.name
        const text = 'tag' in rule ? rule.tag.pattern : 'extension' in rule ? rule.extension.extension : rule.dimension.pattern
        function set(name: string, pattern: string) {
          const next = name === 'tag' ? { tag: { pattern } }
            : name === 'extension' ? { extension: { extension: pattern } } : { dimension: { name, pattern } }
          change(replaceAt<ArchiveHardRejectRule>(rules, i, next))
        }
        return (
          <div key={i} className="grid items-center gap-2 sm:grid-cols-[1fr_2fr_auto]">
            <Select aria-label="拒收范围" options={scopes} value={scope} onValueChange={s => set(s, text)} />
            <Input required aria-label="拒收匹配条件" value={text} pattern={scope === 'extension' ? '[a-zA-Z0-9]+' : undefined}
              placeholder={scope === 'extension' ? 'avi' : '(?i)AIUpscale|AI超分'} onChange={e => set(scope, e.target.value)} />
            <DeleteIconButton title="移除拒收规则" onClick={() => change(rules.filter((_, j) => j !== i))} />
          </div>
        )
      })}
    </SectionCard>
  )
}

function ProfileEditor({ initial, save, close }: EditProps<ArchiveQualityProfileConfig>) {
  const [name, setName] = useState(initial.Name)
  const [config, setConfig] = useState(initial.Config)
  const [enabled, setEnabled] = useState(config.edition_buckets.length > 1)
  const { edition_buckets: buckets, dimensions } = config
  const patch = (values: Partial<ArchiveQualityProfileConfig>) => setConfig({ ...config, ...values })
  const setBuckets = (edition_buckets: typeof buckets) => patch({ edition_buckets })
  const fallback = singleBucket(buckets)
  const addBucket = () => setBuckets([...buckets.slice(0, -1), { name: '', pattern: '' }, ...fallback])
  const active = enabled ? buckets : fallback
  const duplicate = new Set(active.map(b => b.name)).size !== active.length

  return (
    <Editor title={initial.Name ? '编辑质量方案' : '新建质量方案'} close={close} disabled={duplicate}
      save={() => save({ Name: name, Config: { ...config, edition_buckets: active } })}>
      <Field label="方案名称"><Input aria-label="方案名称" required value={name} onChange={e => setName(e.target.value)} /></Field>
      {!initial.Name && <div className="flex flex-wrap items-center gap-2 text-xs text-ink-muted">
        重置为预设
        {(['remux', 'web'] as const).map(id => {
          const title = id === 'remux' ? 'Remux 优先' : '平衡 4K WEB-DL'
          return <Button key={id} size="sm" onClick={() => {
            setName(title)
            setConfig(profilePreset(initial.Config, id))
            setEnabled(initial.Config.edition_buckets.length > 1)
          }}>{title}</Button>
        })}
      </div>}
      <SectionCard title="版本分桶" bodyClassName="space-y-2">
        <SwitchRow label="按版本分桶" hint="按顺序匹配，最后一项始终兜底。关闭并保存会移除自定义分桶，全部版本进入兜底桶竞争。"
          checked={enabled} onCheckedChange={v => { if (v && buckets.length === 1) addBucket(); setEnabled(v) }} />
        {buckets.map((bucket, i) => (!enabled && bucket.pattern !== null) ? null : (
          <div key={i} className="grid items-center gap-2 sm:grid-cols-[1fr_2fr_auto]">
            <Input required value={bucket.name} aria-label="分桶名称" placeholder="分桶名称"
              onChange={e => setBuckets(replaceAt(buckets, i, { ...bucket, name: e.target.value }))} />
            {bucket.pattern === null ? <span className="text-xs text-ink-muted">兜底桶</span> :
              <Input required value={bucket.pattern} aria-label="分桶正则" placeholder="版本匹配正则"
                onChange={e => setBuckets(replaceAt(buckets, i, { ...bucket, pattern: e.target.value }))} />}
            <RowActions rows={buckets} index={i} fixedLast change={items => { setBuckets(items); setEnabled(items.length > 1) }} />
          </div>
        ))}
        {enabled && <Button size="sm" onClick={addBucket}>添加分桶</Button>}
        {duplicate && <p role="alert" className="text-sm text-danger">分桶名称不可重复</p>}
      </SectionCard>
      <SectionCard title="质量权重与档位" bodyClassName="space-y-4">
        <p className="text-xs text-ink-muted">每个维度按顺序取首个匹配的档位。总分为各档分值乘以权重后求和，再加上体积奖励。</p>
        <div className="grid items-start gap-3 md:grid-cols-2">
          {dimensions.map((d, i) => <Dimension key={d.name} value={d} change={v => patch({ dimensions: replaceAt(dimensions, i, v) })} />)}
        </div>
        <div className="grid grid-cols-2 gap-3">
          <NumberField label="体积奖励权重" value={config.size_weight} decimal change={size_weight => patch({ size_weight })} />
          <NumberField label="体积奖励上限" value={config.max_size_bonus} decimal change={max_size_bonus => patch({ max_size_bonus })} />
        </div>
      </SectionCard>
      <HardReject rules={config.hard_reject_tags} change={hard_reject_tags => patch({ hard_reject_tags })} />
    </Editor>
  )
}

export function QualityProfilesTab({ revision }: { revision: number }) {
  const [importing, setImporting] = useState(false)
  return (
    <Documents label="质量方案" client={api.archive.qualityProfiles} revision={revision}
      defaults={report => ({ Name: '', Config: report.Profile })}
      summary={config => <>
        <Badge tone="accent">{config.dimensions.length} 个维度</Badge>
        <Badge>{config.edition_buckets.length === 1 ? '未分桶' : config.edition_buckets.length + ' 个分桶'}</Badge>
        <Badge>{config.hard_reject_tags.length} 条硬拒收</Badge>
      </>}
      actions={reload => <>
        <Button onClick={() => setImporting(true)}><Import className="size-4" />一键导入 SY 规则</Button>
        {importing && <SymediaImport close={() => setImporting(false)} reload={reload} />}
      </>}
      editor={props => <ProfileEditor {...props} />} />
  )
}
