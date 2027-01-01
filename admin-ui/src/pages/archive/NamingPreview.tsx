import { useEffect, useState } from 'react'
import { api, type ArchiveNamingRuleConfig } from '../../api'
import { Field, Input } from '../../components/ui/input'
import { AlertBanner, Badge, SectionCard } from '../../components/ui/primitives'
import type { filenamePreview } from './previewLogic'
import { PathLine } from './shared'

type Parsed = ReturnType<typeof filenamePreview>

export function NamingPreview({ config }: { config: ArchiveNamingRuleConfig }) {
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
