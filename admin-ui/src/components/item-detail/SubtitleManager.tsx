import { useEffect, useLayoutEffect, useRef, useState, type ChangeEvent } from 'react'
import { Download, Search, Upload } from 'lucide-react'
import { api, type BaseItem, type RemoteSubtitle } from '../../api'
import { invalidateViewCache } from '../../lib/viewCache'
import { useFeedback } from '../Feedback'
import { Button, DeleteIconButton } from '../ui/button'
import { AlertBanner } from '../ui/primitives'
import { Select } from '../ui/select'
import { TabsContent } from '../ui/tabs'
import { formatLanguage } from './streamLanguage'

interface SubtitleManagerProps {
  item: BaseItem
  isAdmin: boolean
  initialItemComplete: boolean
  notifyRefresh: () => void
}

// Keep the request owner outside TabsContent so switching tabs preserves results.
export default function SubtitleManager({ item, isAdmin, initialItemComplete, notifyRefresh }: SubtitleManagerProps) {
  const { confirm } = useFeedback()
  const subtitleRead = useRef<AbortController | null>(null)
  const subtitleSeqRef = useRef(0)
  const [subtitleLanguage, setSubtitleLanguage] = useState('chi')
  const [subtitleResults, setSubtitleResults] = useState<RemoteSubtitle[]>([])
  const [subtitleBusy, setSubtitleBusy] = useState(false)
  const [subtitleMessage, setSubtitleMessage] = useState('')
  const [subtitleError, setSubtitleError] = useState('')
  const mounted = useRef(true)
  const subtitleStreams = item.MediaStreams?.filter(s => s.Type === 'Subtitle') || []

  useLayoutEffect(() => {
    mounted.current = true
    return () => {
      mounted.current = false
      subtitleSeqRef.current++
      subtitleRead.current?.abort()
    }
  }, [item.Id])

  useEffect(() => {
    setSubtitleMessage('')
    setSubtitleError('')
    setSubtitleResults([])
  }, [item.Id, initialItemComplete])

  function subtitleCurrent(seq: number) {
    return mounted.current && seq === subtitleSeqRef.current
  }

  async function handleSubtitleSearch() {
    if (!mounted.current || subtitleBusy) return
    const seq = ++subtitleSeqRef.current
    const controller = new AbortController()
    subtitleRead.current = controller
    setSubtitleBusy(true)
    setSubtitleError('')
    setSubtitleMessage('')
    setSubtitleResults([])
    try {
      const results = await api.searchRemoteSubtitles(item.Id, subtitleLanguage, controller.signal)
      if (!subtitleCurrent(seq)) return
      setSubtitleResults(results)
      if (results.length === 0) setSubtitleMessage('没有找到匹配的字幕')
    } catch (error) {
      if (subtitleCurrent(seq)) setSubtitleError(error instanceof Error ? error.message : '字幕搜索失败')
    } finally {
      if (subtitleCurrent(seq)) setSubtitleBusy(false)
    }
  }

  async function runSubtitleMutation(mutate: () => Promise<void>, message: string, fallback: string) {
    if (!mounted.current || subtitleBusy) return
    const seq = ++subtitleSeqRef.current
    setSubtitleBusy(true)
    setSubtitleError('')
    setSubtitleMessage('')
    try {
      await mutate()
      invalidateViewCache(['page:home', 'page:media:', 'page:metadata:', 'page:collections'])
      if (!subtitleCurrent(seq)) return
      setSubtitleMessage(message)
      setSubtitleResults([])
      notifyRefresh()
    } catch (error) {
      if (subtitleCurrent(seq)) setSubtitleError(error instanceof Error ? error.message : fallback)
    } finally {
      if (subtitleCurrent(seq)) setSubtitleBusy(false)
    }
  }

  async function handleSubtitleDownload(result: RemoteSubtitle) {
    await runSubtitleMutation(
      () => api.downloadRemoteSubtitle(item.Id, result.Id),
      '字幕已下载并添加到媒体信息',
      '字幕下载失败',
    )
  }

  async function handleSubtitleUpload(event: ChangeEvent<HTMLInputElement>) {
    const file = event.target.files?.[0]
    event.target.value = ''
    if (!file) return
    await runSubtitleMutation(
      () => api.uploadSubtitle(item.Id, file, subtitleLanguage),
      '字幕已上传并添加到媒体信息',
      '字幕上传失败',
    )
  }

  async function handleSubtitleDelete(index?: number) {
    if (index === undefined || subtitleBusy) return
    const seq = ++subtitleSeqRef.current
    const ok = await confirm({ title: '删除外部字幕', confirmLabel: '删除', danger: true })
    if (!ok || !subtitleCurrent(seq)) return
    await runSubtitleMutation(() => api.deleteSubtitle(item.Id, index), '字幕已删除', '字幕删除失败')
  }

  return (
    <TabsContent value="subtitles" className="space-y-4">
      <div className="flex flex-wrap items-center gap-2">
        <div className="w-32">
          <Select
            value={subtitleLanguage}
            disabled={subtitleBusy}
            onValueChange={language => {
              if (subtitleBusy) return
              subtitleSeqRef.current++
              setSubtitleLanguage(language)
              setSubtitleResults([])
              setSubtitleMessage('')
              setSubtitleError('')
            }}
            aria-label="字幕语言"
            options={[
              { value: 'chi', label: '简体中文' },
              { value: 'zht', label: '繁体中文' },
              { value: 'eng', label: '英语' },
              { value: 'jpn', label: '日语' },
              { value: 'kor', label: '韩语' },
            ]}
          />
        </div>
        <Button variant="primary" size="sm" onClick={() => void handleSubtitleSearch()} disabled={subtitleBusy}>
          <Search className="h-3.5 w-3.5" />
          搜索字幕
        </Button>
        {isAdmin && (
          <label className="inline-flex h-8 items-center gap-1.5 rounded-md border border-line-strong bg-subtle px-3 text-xs font-medium text-ink cursor-pointer hover:bg-muted-bg">
            <Upload className="h-3.5 w-3.5" />
            上传字幕
            <input
              type="file"
              accept=".srt,.ass,.ssa,.vtt,.webvtt,.sub,.smi,.ttml,application/x-subrip,text/vtt,text/plain"
              hidden
              onChange={handleSubtitleUpload}
              disabled={subtitleBusy}
            />
          </label>
        )}
      </div>

      {subtitleError && <AlertBanner tone="error">{subtitleError}</AlertBanner>}
      {subtitleMessage && <AlertBanner tone="info">{subtitleMessage}</AlertBanner>}

      <div className="space-y-2">
        <div className="text-xs font-semibold text-ink-muted">已有字幕 ({subtitleStreams.length})</div>
        {subtitleStreams.length === 0 ? (
          <div className="text-xs text-ink-faint">暂无字幕</div>
        ) : (
          <div className="rounded-xl border border-line bg-canvas/40 divide-y divide-line">
            {subtitleStreams.map((stream, index) => (
              <div key={`${stream.Index ?? index}-${stream.Title || ''}`} className="flex items-center justify-between gap-3 px-3.5 py-2.5">
                <div className="min-w-0">
                  <div className="truncate text-[13px] font-medium text-ink">
                    {stream.Title || `${formatLanguage(stream.Language) || '未知语言'}字幕`}
                  </div>
                  <div className="text-xs text-ink-faint">
                    {formatLanguage(stream.Language) || '未知语言'} · {(stream.Codec || 'subtitle').toUpperCase()} · {stream.IsExternal ? '外部' : '内嵌'}
                  </div>
                </div>
                {isAdmin && stream.IsExternal && (
                  <DeleteIconButton
                    title="删除外部字幕"
                    onClick={() => void handleSubtitleDelete(stream.Index)}
                    disabled={subtitleBusy}
                  />
                )}
              </div>
            ))}
          </div>
        )}
      </div>

      {subtitleResults.length > 0 && (
        <div className="space-y-2">
          <div className="text-xs font-semibold text-ink-muted">搜索结果 ({subtitleResults.length})</div>
          <div className="rounded-xl border border-line bg-canvas/40 divide-y divide-line">
            {subtitleResults.map(result => (
              <div key={result.Id} className="flex items-center justify-between gap-3 px-3.5 py-2.5">
                <div className="min-w-0">
                  <div className="truncate text-[13px] font-medium text-ink">{result.Name}</div>
                  <div className="text-xs text-ink-faint">
                    {formatLanguage(result.Language) || result.Language || '未知语言'} · {result.Format.toUpperCase()}
                    {result.DownloadCount ? ` · ${result.DownloadCount} 次下载` : ''}
                    {result.IsHearingImpaired ? ' · 听障' : ''}
                  </div>
                </div>
                <Button variant="ghost" size="icon-sm" title="下载" onClick={() => void handleSubtitleDownload(result)} disabled={subtitleBusy}>
                  <Download className="h-4 w-4" />
                </Button>
              </div>
            ))}
          </div>
        </div>
      )}
    </TabsContent>
  )
}
