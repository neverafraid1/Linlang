import { useEffect, useState } from 'react'
import { api, type ArchiveCategoryRule, type ArchiveNamingRuleConfig, type ArchiveRewriteRule, type ArchiveTextMatch } from '../../api'
import { StringListInput } from '../../components/StringListInput'
import { Button, DeleteIconButton } from '../../components/ui/button'
import { Field, Input } from '../../components/ui/input'
import { AlertBanner, Badge, SectionCard } from '../../components/ui/primitives'
import { Select } from '../../components/ui/select'
import { SwitchRow } from '../../components/ui/switch'
import type { filenamePreview } from './previewLogic'
import { Documents, Editor, type EditProps, NumberField, PathLine, replaceAt, RowActions } from './shared'

function Categories({ label, rows, change }: {
  label: string; rows: ArchiveCategoryRule[]; change: (value: ArchiveCategoryRule[]) => void
}) {
  const add = () => change([...rows.slice(0, -1), {
    name: '', original_language: [], genre_ids: [], origin_country: [], fallback: false,
  }, rows[rows.length - 1]])
  return (
    <SectionCard title={label + '分类'} action={<Button size="sm" onClick={add}>添加分类</Button>} bodyClassName="space-y-3">
      <p className="text-xs text-ink-muted">顺序匹配，字段之间须同时满足，同一字段内匹配任意一项。末行固定兜底。</p>
      {rows.map((row, i) => {
        const patch = (v: Partial<ArchiveCategoryRule>) => change(replaceAt(rows, i, { ...row, ...v }))
        const ids = row.genre_ids
        const filters = [ids.filter(Number.isFinite), row.original_language, row.origin_country]
          .filter(list => list.length).map(list => list.join(', ')).join(' · ')
        return (
          <div key={i} className="space-y-2 rounded-lg bg-subtle p-3">
            <div className="flex items-center gap-2">
              <Input required aria-label={label + '分类名称'} value={row.name} onChange={e => patch({ name: e.target.value })} />
              {row.fallback ? <Badge className="shrink-0">兜底分类</Badge> : <RowActions rows={rows} index={i} fixedLast change={change} />}
            </div>
            {!row.fallback && <details className="space-y-2 text-xs">
              <summary className="cursor-pointer break-all text-accent">匹配条件 · {filters || '至少添加一项'}</summary>
              {ids.map((id, index) => (
                <div key={index} className="flex items-center gap-2">
                  <Input type="number" min={1} max={2147483647} required aria-label="类型 ID" value={Number.isFinite(id) ? id : ''}
                    onChange={e => patch({ genre_ids: replaceAt(ids, index, e.target.valueAsNumber) })} />
                  <DeleteIconButton title="移除类型 ID" onClick={() => patch({ genre_ids: ids.filter((_, j) => j !== index) })} />
                </div>
              ))}
              <Button size="sm" onClick={() => patch({ genre_ids: [...ids, NaN] })}>添加类型 ID</Button>
              <StringListInput label="原始语言" values={row.original_language} placeholder="zh" onChange={original_language => patch({ original_language })} />
              <StringListInput label="出品国家" values={row.origin_country} placeholder="CN" onChange={origin_country => patch({ origin_country })} />
            </details>}
          </div>
        )
      })}
    </SectionCard>
  )
}

function Matcher({ value, change }: { value: ArchiveTextMatch; change: (v: ArchiveTextMatch) => void }) {
  const regex = 'regex' in value
  const text = regex ? value.regex : value.literal
  return (
    <div className="grid grid-cols-[7rem_1fr] gap-2">
      <Select aria-label="匹配方式" options={[{ value: 'literal', label: '字面量' }, { value: 'regex', label: '正则' }]}
        value={regex ? 'regex' : 'literal'} onValueChange={v => change(v === 'regex' ? { regex: text } : { literal: text })} />
      <Input aria-label="匹配内容" value={text} required placeholder="匹配内容"
        onChange={e => change(regex ? { regex: e.target.value } : { literal: e.target.value })} />
    </div>
  )
}

type Offset = Extract<ArchiveRewriteRule, { season_episode_offset: unknown }>['season_episode_offset']

function OffsetRow({ rule, change }: { rule: Offset; change: (value: Offset) => void }) {
  const patch = (v: Partial<Offset>) => change({ ...rule, ...v })
  const range = rule.episode_range
  return (
    <>
      <Field label="匹配片名"><Matcher value={rule.match_title_or_pattern} change={match_title_or_pattern => patch({ match_title_or_pattern })} /></Field>
      <div className="grid grid-cols-2 gap-2 sm:grid-cols-4">
        <NumberField label="原季" value={rule.from_season} max={9999} change={from_season => patch({ from_season })} />
        <NumberField label="目标季" value={rule.target_season} max={9999} change={target_season => patch({ target_season })} />
        <NumberField label="集号偏移" min={-2147483648} max={2147483647} value={rule.episode_offset} change={episode_offset => patch({ episode_offset })} />
        <Field label="目标 ID（可选）">
          <Input aria-label="目标 ID" placeholder="tmdb-42" value={rule.target_provider_id ?? ''} onChange={e => patch({ target_provider_id: e.target.value || null })} />
        </Field>
      </div>
      <SwitchRow label="限定原集号范围" checked={!!range} onCheckedChange={v => patch({ episode_range: v ? [1, 1] : null })} />
      {range && <div className="grid grid-cols-2 gap-2">
        <NumberField label="从第几集" value={range[0]} change={v => patch({ episode_range: [v, range[1]] })} />
        <NumberField label="至第几集" min={range[0]} value={range[1]} change={v => patch({ episode_range: [range[0], v] })} />
      </div>}
    </>
  )
}

function Rewrites({ rules, change }: { rules: ArchiveRewriteRule[]; change: (rows: ArchiveRewriteRule[]) => void }) {
  return (
    <SectionCard title="识别纠偏" bodyClassName="space-y-3">
      <p className="text-xs text-ink-muted">按以下顺序处理文件名。集号偏移同时影响起始和结束集。第 0 季代表特别篇。</p>
      {rules.map((row, i) => {
        const update = (v: ArchiveRewriteRule) => change(replaceAt(rules, i, v))
        const replace = 'filename_replace' in row ? row.filename_replace : null
        return (
          <div key={i} className="space-y-2 rounded-lg border border-line p-3">
            <div className="flex items-center justify-between">
              <Badge tone="accent">{i + 1} · {replace ? '文件名替换' : '季集偏移'}</Badge>
              <RowActions rows={rules} index={i} change={change} />
            </div>
            {'season_episode_offset' in row && <OffsetRow rule={row.season_episode_offset} change={season_episode_offset => update({ season_episode_offset })} />}
            {replace && <div className="grid gap-2 sm:grid-cols-2">
              <Matcher value={replace.pattern} change={pattern => update({ filename_replace: { ...replace, pattern } })} />
              <Input aria-label="替换为" placeholder="替换为（留空删除匹配文本）" value={replace.replacement}
                onChange={e => update({ filename_replace: { ...replace, replacement: e.target.value } })} />
            </div>}
          </div>
        )
      })}
      <div className="flex flex-wrap gap-2">
        <Button size="sm" onClick={() => change([...rules, { season_episode_offset: {
          match_title_or_pattern: { literal: '' }, from_season: 1, episode_range: null, target_provider_id: null,
          target_season: 1, episode_offset: 0,
        } }])}>添加季集偏移</Button>
        <Button size="sm" onClick={() => change([...rules, { filename_replace: { pattern: { regex: '' }, replacement: '' } }])}>添加文件名替换</Button>
      </div>
    </SectionCard>
  )
}

type Parsed = ReturnType<typeof filenamePreview>

function NamingPreview({ config }: { config: ArchiveNamingRuleConfig }) {
  const [path, setPath] = useState('Big.Fish.2003.{tmdb-587}.IMAX.2160p.WEB-DL-FD.mkv')
  const [genres, setGenres] = useState('')
  const [language, setLanguage] = useState('')
  const [countries, setCountries] = useState('')
  const [result, setResult] = useState<Parsed & { target: string }>()
  const [error, setError] = useState('')

  useEffect(() => {
    setResult(undefined)
    setError('')
    if (!path.trim()) return
    const controller = new AbortController()
    let worker: Worker | undefined
    let deadline: number | undefined
    const stop = () => {
      window.clearTimeout(deadline)
      worker?.terminate()
    }
    function fail(message: string) {
      stop()
      if (!controller.signal.aborted) setError(message)
    }
    const debounce = window.setTimeout(() => {
      const values = (v: string) => v.split(/[,，\s]+/).filter(Boolean)
      const genreIds = values(genres).map(Number)
      if (genreIds.some(id => !Number.isSafeInteger(id) || id <= 0)) return fail('类型 ID 需为正整数')
      try {
        worker = new Worker(new URL('./preview.worker.ts', import.meta.url), { type: 'module' })
        deadline = window.setTimeout(() => fail('样例解析耗时过长，请检查正则与纠偏规则'), 2000)
        worker.onerror = () => fail('无法加载样例解析器')
        worker.onmessage = ({ data }: MessageEvent<Parsed | { error: string }>) => {
          stop()
          if ('error' in data) return fail('样例解析失败 · ' + data.error)
          void api.archive.preview({ Config: config, Context: data.context }, controller.signal)
            .then(response => {
              if (!controller.signal.aborted) setResult({ ...data, target: response.RelativePath })
            })
            .catch(reason => fail(reason instanceof Error ? reason.message : '预览失败'))
        }
        worker.postMessage([path, config, { genres: genreIds, language, countries: values(countries) }])
      } catch (reason) {
        fail(reason instanceof Error ? reason.message : '无法启动预览')
      }
    }, 320)
    return () => {
      window.clearTimeout(debounce)
      stop()
      controller.abort()
    }
  }, [config, path, genres, language, countries])

  const ctx = result?.context
  return (
    <SectionCard title="实时文件名试算" bodyClassName="space-y-3">
      <p className="text-xs leading-5 text-ink-muted">浏览器根据文件名和样例元数据估算识别结果，服务器校验规则并渲染相对路径。浏览器正则与 Rust 语法有差异，实际识别和探测请用任务干跑核实。</p>
      <Field label="样例文件名或相对路径">
        <Input aria-label="样例文件名或相对路径" maxLength={4096} value={path} onChange={e => setPath(e.target.value)} />
      </Field>
      <div className="grid grid-cols-3 gap-2">
        <Field label="类型 ID"><Input aria-label="样例类型 ID" placeholder="16, 99" value={genres} onChange={e => setGenres(e.target.value)} /></Field>
        <Field label="原始语言"><Input aria-label="样例原始语言" placeholder="zh" value={language} onChange={e => setLanguage(e.target.value)} /></Field>
        <Field label="出品国家"><Input aria-label="样例出品国家" placeholder="CN, HK" value={countries} onChange={e => setCountries(e.target.value)} /></Field>
      </div>
      {error && <AlertBanner>{error}</AlertBanner>}
      {result && ctx ? <div className="space-y-2 rounded-lg bg-accent-soft/60 p-3" aria-live="polite">
        <div className="flex flex-wrap gap-1.5 text-xs">
          <Badge tone="accent">{ctx.Title} · {ctx.Year ?? '年份未知'}</Badge>
          {Object.entries(result.ids).map(([name, id]) => <Badge key={name}>{name.toUpperCase()} {id}</Badge>)}
          {!Object.keys(result.ids).length && <Badge>无提供商 ID</Badge>}
          <Badge>发布组 · {ctx.ReleaseGroup ?? '未知'}</Badge>
          <Badge>版本 · {ctx.Edition ?? '未标注'}</Badge>
          <Badge>分类 · {ctx.Category ?? '未匹配'}</Badge>
          {ctx.Episode && <Badge>第 {ctx.Episode.Season} 季 · {ctx.Episode.Start} 至 {ctx.Episode.End ?? ctx.Episode.Start} 集</Badge>}
        </div>
        <PathLine label="目标相对路径" path={result.target} />
      </div> : !error && <p className="text-xs text-ink-muted">{path.trim() ? '正在试算…' : '请输入样例文件名'}</p>}
    </SectionCard>
  )
}

function NamingEditor({ initial, close, save }: EditProps<ArchiveNamingRuleConfig>) {
  const [name, setName] = useState(initial.Name)
  const [config, set] = useState(initial.Config)
  const patch = (v: Partial<typeof config>) => set({ ...config, ...v })
  const { categories } = config
  return (
    <Editor title={initial.Name ? '编辑命名规则' : '新建命名规则'} close={close} save={() => save({ Name: name, Config: config })}>
      <Field label="规则名称"><Input required aria-label="规则名称" value={name} onChange={e => setName(e.target.value)} /></Field>
      <div className="grid gap-3 md:grid-cols-2">
        {(['movie_template', 'tv_template'] as const).map(key => {
          const label = key === 'movie_template' ? '电影' : '剧集'
          return <SectionCard key={key} title={label + '模板'} bodyClassName="space-y-3">
            {(['directory', 'filename'] as const).map(field => {
              const title = label + (field === 'directory' ? '目录' : '文件名')
              return <Field key={field} label={title}>
                <Input required aria-label={title} className="font-mono text-xs" value={config[key][field]}
                  onChange={e => patch({ [key]: { ...config[key], [field]: e.target.value } })} />
              </Field>
            })}
          </SectionCard>
        })}
      </div>
      <details className="text-xs text-ink-muted">
        <summary className="cursor-pointer text-accent">可用模板变量</summary>
        <code className="mt-2 block leading-6">{'{{category}} {{first_letter}} {{title}} {{year}} {{tmdb_id}} {{season}} {{season_episode}} {{edition}} {{video_format}} {{resource_type}} {{dolby_vision}} {{dynamic_range}} {{color_depth}} {{video_codec}} {{audio_codec}} {{frame_rate}} {{subtitle}} {{releaseGroup}} {{ext}}'}</code>
      </details>
      <NamingPreview config={config} />
      <div className="grid items-start gap-3 md:grid-cols-2">
        <Categories label="电影" rows={categories.movie} change={movie => patch({ categories: { ...categories, movie } })} />
        <Categories label="剧集" rows={categories.tv} change={tv => patch({ categories: { ...categories, tv } })} />
      </div>
      <Rewrites rules={config.rewrite_rules} change={rewrite_rules => patch({ rewrite_rules })} />
      <SectionCard title="自定义发布组">
        <StringListInput label="发布组" values={config.custom_release_groups} onChange={custom_release_groups => patch({ custom_release_groups })} />
      </SectionCard>
    </Editor>
  )
}

export function NamingRulesTab({ revision }: { revision: number }) {
  return (
    <Documents label="命名规则" client={api.archive.namingRules} revision={revision}
      defaults={report => ({ Name: '', Config: report.Naming })}
      summary={config => <>
        <Badge tone="accent">电影 {config.categories.movie.length} 类</Badge>
        <Badge tone="accent">剧集 {config.categories.tv.length} 类</Badge>
        <Badge>{config.rewrite_rules.length} 条纠偏</Badge>
        <Badge>{config.custom_release_groups.length} 个发布组</Badge>
      </>}
      editor={props => <NamingEditor {...props} />} />
  )
}
