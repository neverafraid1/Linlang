import { RefreshCw } from 'lucide-react'
import type { BaseItem } from '../../api'
import { cn } from '../../lib/utils'
import { Button } from '../ui/button'
import { Badge, LoadingState } from '../ui/primitives'
import { formatLanguage } from './streamLanguage'
import type { ItemIdentification } from './useItemIdentification'

interface MediaStreamsPanelProps {
  item: BaseItem
  detailLoading: boolean
  probe: Pick<ItemIdentification, 'canProbeMedia' | 'scraping' | 'scrapeMsg' | 'scrapeError' | 'handleMediaProbe'>
}

export default function MediaStreamsPanel({ item, detailLoading, probe }: MediaStreamsPanelProps) {
  if (detailLoading && !item.MediaStreams) return <LoadingState />
  const { canProbeMedia, scraping, scrapeMsg, scrapeError, handleMediaProbe } = probe
  const videoStream = item.MediaStreams?.find(s => s.Type === 'Video')
  const audioStreams = item.MediaStreams?.filter(s => s.Type === 'Audio') || []
  const subtitleStreams = item.MediaStreams?.filter(s => s.Type === 'Subtitle') || []

  return (
    <>
      {videoStream && (
        <div className="space-y-1.5">
          <div className="text-xs font-semibold text-ink-muted">视频</div>
          <div className="flex flex-wrap gap-4 rounded-xl border border-line bg-canvas/40 px-4 py-2.5 text-[13px]">
            {videoStream.Codec && <span><span className="text-ink-faint">编码 </span>{videoStream.Codec.toUpperCase()}</span>}
            {videoStream.Width && videoStream.Height && (
              <span><span className="text-ink-faint">分辨率 </span>{videoStream.Width}×{videoStream.Height}</span>
            )}
            {videoStream.AverageFrameRate && (
              <span><span className="text-ink-faint">帧率 </span>{videoStream.AverageFrameRate.toFixed(2)} fps</span>
            )}
          </div>
        </div>
      )}

      {audioStreams.length > 0 && (
        <div className="space-y-1.5">
          <div className="text-xs font-semibold text-ink-muted">音频</div>
          <div className="space-y-1.5">
            {audioStreams.map((s, i) => (
              <div key={i} className="flex flex-wrap items-center gap-4 rounded-xl border border-line bg-canvas/40 px-4 py-2.5 text-[13px]">
                {s.Codec && <span><span className="text-ink-faint">编码 </span>{s.Codec.toUpperCase()}</span>}
                {s.Channels && <span><span className="text-ink-faint">声道 </span>{s.Channels}</span>}
                {s.SampleRate && <span><span className="text-ink-faint">采样率 </span>{s.SampleRate} Hz</span>}
                {formatLanguage(s.Language) && <span><span className="text-ink-faint">语言 </span>{formatLanguage(s.Language)}</span>}
                {s.IsDefault && <Badge tone="accent">默认</Badge>}
              </div>
            ))}
          </div>
        </div>
      )}

      {subtitleStreams.length > 0 && (
        <div className="space-y-1.5">
          <div className="text-xs font-semibold text-ink-muted">字幕</div>
          <div className="space-y-1.5">
            {subtitleStreams.map((s, i) => (
              <div key={i} className="flex flex-wrap items-center gap-4 rounded-xl border border-line bg-canvas/40 px-4 py-2.5 text-[13px]">
                {s.Codec && <span>{s.Codec.toUpperCase()}</span>}
                {formatLanguage(s.Language) && <span>{formatLanguage(s.Language)}</span>}
                {s.Title && <span className="text-ink-muted">{s.Title}</span>}
                {s.IsDefault && <Badge tone="accent">默认</Badge>}
              </div>
            ))}
          </div>
        </div>
      )}

      {!videoStream && audioStreams.length === 0 && subtitleStreams.length === 0 && (
        <div className="py-6 text-center text-xs text-ink-faint">暂无媒体流信息</div>
      )}

      {canProbeMedia && (
        <div className="flex flex-wrap items-center gap-3 pt-2 border-t border-line">
          <Button variant="secondary" size="sm" disabled={scraping} onClick={() => void handleMediaProbe()}>
            <RefreshCw className={cn('h-3.5 w-3.5', scraping && 'animate-spin')} />
            {videoStream || audioStreams.length > 0 ? '重新探测媒体信息' : '探测媒体信息'}
          </Button>
          {scrapeMsg && <span className="text-xs text-accent">{scrapeMsg}</span>}
          {scrapeError && <span className="text-xs text-danger">{scrapeError}</span>}
        </div>
      )}
    </>
  )
}
