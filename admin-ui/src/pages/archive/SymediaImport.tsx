import { useState } from 'react'
import { api, type ArchiveSymediaImportReport, type ArchiveSymediaImportRequest } from '../../api'
import { useFeedback } from '../../components/Feedback'
import { Button } from '../../components/ui/button'
import { Field, Input, Textarea } from '../../components/ui/input'
import { AlertBanner, Card } from '../../components/ui/primitives'
import { SwitchRow } from '../../components/ui/switch'
import { formatDiagnostic, importAllowed } from '../archiveLogic'
import { Editor } from './shared'

const sections = {
  MetaWeight: ['meta_weight JSON', '原始 JSON 对象，保留键顺序和原始数值'],
  CategoryYaml: ['category.yaml', '粘贴 movie 和 tv 分类规则'],
  CustomKeywords: ['custom_keywords', '每行一条识别词或粘贴 JSON 数组'],
} as const

export function SymediaImport({ close, reload }: { close: () => void; reload: () => void }) {
  const { toast } = useFeedback()
  const [draft, setDraft] = useState<ArchiveSymediaImportRequest>({})
  const [report, setReport] = useState<ArchiveSymediaImportReport>()
  const [accepted, setAccepted] = useState(false)
  const [loading, setLoading] = useState(false)
  const [error, setError] = useState('')
  const [profileName, setProfileName] = useState('SY 质量方案')
  const [namingName, setNamingName] = useState('SY 命名规则')
  const [savedProfile, setSavedProfile] = useState(false)
  const blocked = report && !importAllowed(report.Diagnostics, true)
  const allowed = report && importAllowed(report.Diagnostics, accepted)
  const warned = !!report?.Diagnostics.length
  const naming = !!(draft.CategoryYaml || draft.CustomKeywords)

  async function preview() {
    setError('')
    setReport(undefined)
    setAccepted(false)
    setLoading(true)
    try {
      setReport(await api.archive.importSymedia(draft))
    } catch (e) {
      setError(e instanceof Error ? e.message : 'SY 解析失败')
    } finally {
      setLoading(false)
    }
  }

  async function save() {
    if (!report || !allowed) throw new Error('请先完成规则检查')
    // Separate endpoints. If the second write fails, retry only the unsaved document.
    if (draft.MetaWeight && !savedProfile) {
      await api.archive.qualityProfiles.create({ Name: profileName, Config: report.Profile })
      setSavedProfile(true)
      reload()
    }
    if (naming) await api.archive.namingRules.create({ Name: namingName, Config: report.Naming })
    toast.success('已导入 SY 规则，可在对应标签页编辑和绑定')
  }

  return (
    <Editor title="一键导入 SY 规则" close={close} save={save}
      disabled={loading || !allowed} submit={savedProfile ? '继续保存命名规则' : '保存为新配置'}>
      <p className="text-sm text-ink-muted">至少填写一项。权重会创建质量方案，分类和识别词会创建命名规则，现有配置保持不变。</p>
      <div className="grid gap-3 md:grid-cols-3">
        {(Object.keys(sections) as Array<keyof typeof sections>).map(key => (
          <Field key={key} label={sections[key][0]}>
            <Textarea aria-label={sections[key][0]} rows={7} className="font-mono text-xs" spellCheck={false}
              disabled={loading || savedProfile} placeholder={sections[key][1]} value={draft[key] ?? ''} onChange={e => {
                setDraft({ ...draft, [key]: e.target.value || undefined })
                setReport(undefined)
                setError('')
              }} />
          </Field>
        ))}
      </div>
      <Button disabled={loading || savedProfile || !Object.values(draft).some(Boolean)} onClick={() => void preview()}>
        {loading ? '检查中…' : '检查并预览'}
      </Button>
      {error && <AlertBanner>{error}</AlertBanner>}
      {report && <>
        {warned ? <Card className="space-y-2 border-warning/40 bg-warning-soft p-3 text-sm text-warning">
          <strong>{blocked ? '存在无法等价转换的规则，请修正输入后重新检查。' : '请核实转换建议和保留的默认值。'}</strong>
          {report.Diagnostics.map((d, i) => <p key={i} className="whitespace-pre-wrap break-all">{formatDiagnostic(d)}</p>)}
          {!blocked && <SwitchRow label="已逐项检查并接受上述转换" checked={accepted} onCheckedChange={setAccepted} />}
        </Card> : <AlertBanner tone="success">预检通过 · 已转换 {report.Matchers.length} 个匹配器</AlertBanner>}
        {savedProfile && <AlertBanner tone="info">质量方案「{profileName}」已保存。命名规则尚未保存，再次提交只会保存命名规则。</AlertBanner>}
        <div className="grid gap-3 sm:grid-cols-2">
          {draft.MetaWeight && <Field label="质量方案名称"><Input required disabled={savedProfile} value={profileName} onChange={e => setProfileName(e.target.value)} /></Field>}
          {naming && <Field label="命名规则名称"><Input required value={namingName} onChange={e => setNamingName(e.target.value)} /></Field>}
        </div>
        <details>
          <summary className="cursor-pointer text-sm text-accent">查看转换结果 · {report.Profile.hard_reject_tags.length} 条硬拒收 / {report.Naming.rewrite_rules.length} 条纠偏</summary>
          <pre className="mt-2 max-h-72 overflow-auto bg-subtle p-3 text-xs">{JSON.stringify({
            Profile: draft.MetaWeight ? report.Profile : undefined, Naming: naming ? report.Naming : undefined, Matchers: report.Matchers,
          }, null, 2)}</pre>
        </details>
      </>}
    </Editor>
  )
}
