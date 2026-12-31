import { Film, Star, Tv } from 'lucide-react'
import type { BaseItem } from '../../api'
import { formatBytes, formatRuntime, itemImageUrl } from '../../lib/format'
import { encodePathSegment } from '../../lib/urls'
import { cn } from '../../lib/utils'
import SafeImage from '../SafeImage'
import { DialogHeader, DialogTitle } from '../ui/dialog'
import { Badge, LoadingState } from '../ui/primitives'

const TYPE_LABELS: Record<string, string> = {
  Movie: '电影', Series: '剧集', Episode: '单集', Season: '季',
  MusicAlbum: '专辑', Audio: '音乐', Folder: '文件夹', CollectionFolder: '媒体库',
}

function bangumiExternalUrl(itemType: string, rawId?: string): string | undefined {
  const id = rawId?.trim()
  if (!id || !/^\d+$/.test(id)) return undefined
  return itemType === 'Episode'
    ? `https://bgm.tv/ep/${encodePathSegment(id)}`
    : `https://bgm.tv/subject/${encodePathSegment(id)}`
}

export function ItemHeader({ item }: { item: BaseItem }) {
  const backdropUrl = item.BackdropImageTags?.[0]
    ? itemImageUrl(item.Id, 'Backdrop', { tag: item.BackdropImageTags[0], maxWidth: 1200, quality: 80 })
    : null
  const posterUrl = item.ImageTags?.Primary
    ? itemImageUrl(item.Id, 'Primary', { tag: item.ImageTags.Primary, maxHeight: 400, quality: 85 })
    : null
  const tagline = item.TagLine || item.Tagline || item.Taglines?.[0]

  return (
    <>
      {backdropUrl && (
        <div
          className="relative h-40 shrink-0 bg-cover bg-center"
          style={{ backgroundImage: `url("${backdropUrl}")` }}
        >
          <div className="absolute inset-0 bg-gradient-to-b from-slate-950/20 via-transparent to-surface" />
        </div>
      )}

      <div className="px-6 pt-5 pb-3 border-b border-line shrink-0">
        <div className="flex gap-4">
          <SafeImage
            src={posterUrl}
            alt={item.Name}
            className="h-36 w-24 shrink-0 rounded-lg border border-line object-cover"
            fallback={
              <div className="flex h-36 w-24 shrink-0 items-center justify-center rounded-lg border border-line bg-subtle text-ink-faint">
                {item.Type === 'Series' ? <Tv className="h-7 w-7" /> : <Film className="h-7 w-7" />}
              </div>
            }
          />
          <div className="min-w-0 flex-1 pr-7">
            <DialogHeader className="mb-1.5 pr-0">
              <DialogTitle className="text-lg">{item.Name}</DialogTitle>
            </DialogHeader>
            {tagline && <p className="mb-2 text-xs italic text-ink-muted">{tagline}</p>}
            <div className="mb-2 flex flex-wrap gap-1.5">
              {item.ProductionYear && <Badge>{item.ProductionYear}</Badge>}
              {item.OfficialRating && <Badge>{item.OfficialRating}</Badge>}
              {item.CommunityRating && (
                <Badge tone="accent">
                  <Star className="h-3 w-3 fill-current" />
                  {item.CommunityRating.toFixed(1)}
                </Badge>
              )}
              {item.RunTimeTicks && <Badge>{formatRuntime(item.RunTimeTicks, 'zh')}</Badge>}
              <Badge>{TYPE_LABELS[item.Type] || item.Type}</Badge>
              {item.Container && <Badge>{item.Container.toUpperCase()}</Badge>}
            </div>
            {item.Genres && item.Genres.length > 0 && (
              <div className="mb-2 flex flex-wrap gap-1">
                {item.Genres.map(g => <Badge key={g}>{g}</Badge>)}
              </div>
            )}
            {item.Overview && (
              <p className="line-clamp-3 text-xs leading-relaxed text-ink-muted">{item.Overview}</p>
            )}
          </div>
        </div>
      </div>
    </>
  )
}

export function ItemOverviewPanel({ item }: { item: BaseItem }) {
  return (
    <div className="divide-y divide-line text-[13px]">
      {([
        { label: 'ID', value: item.Id, mono: true },
        { label: '类型', value: TYPE_LABELS[item.Type] || item.Type },
        { label: '年份', value: item.ProductionYear || '-' },
        { label: '评分', value: item.CommunityRating ? `${item.CommunityRating.toFixed(1)} / 10` : '-' },
        { label: '分级', value: item.OfficialRating || '-' },
        { label: '时长', value: item.RunTimeTicks ? formatRuntime(item.RunTimeTicks, 'zh') : '-' },
        { label: '文件大小', value: formatBytes(item.Size, { zeroAsEmpty: true, empty: '-' }) },
        { label: '文件路径', value: item.Path || '-', mono: true },
        { label: 'TMDB', value: item.ProviderIds?.Tmdb || '-', mono: true },
        { label: 'IMDB', value: item.ProviderIds?.Imdb || '-', mono: true },
        { label: 'TVDB', value: item.ProviderIds?.Tvdb || '-', mono: true },
        {
          label: 'Bangumi',
          value: item.ProviderIds?.Bangumi || '-',
          mono: true,
          href: bangumiExternalUrl(item.Type, item.ProviderIds?.Bangumi),
        },
        ...(item.Studios && item.Studios.length > 0
          ? [{ label: '制作公司', value: item.Studios.map(s => s.Name).join(', ') }]
          : []),
      ] as Array<{ label: string; value: string | number; mono?: boolean; href?: string }>).map(row => (
        <div key={row.label} className="grid grid-cols-[96px_minmax(0,1fr)] gap-3 py-2">
          <span className="text-ink-faint">{row.label}</span>
          <span className={cn('text-ink break-all', row.mono && 'font-mono text-xs')}>
            {row.href ? (
              <a
                href={row.href}
                target="_blank"
                rel="noopener noreferrer"
                className="text-accent hover:underline"
              >
                {String(row.value)}
              </a>
            ) : (
              String(row.value)
            )}
          </span>
        </div>
      ))}
    </div>
  )
}

export function PeoplePanel({ item, detailLoading }: { item: BaseItem; detailLoading: boolean }) {
  if (detailLoading && !item.People) return <LoadingState />
  return item.People && item.People.length > 0 ? (
    <div className="grid grid-cols-2 sm:grid-cols-3 md:grid-cols-4 gap-2.5">
      {item.People.slice(0, 24).map((p, i) => (
        <div key={i} className="rounded-xl border border-line bg-canvas/40 px-3 py-2.5">
          <div className="truncate text-[13px] font-medium text-ink">{p.Name}</div>
          <div className="truncate text-xs text-ink-faint">{p.Role || p.Type || '-'}</div>
        </div>
      ))}
    </div>
  ) : (
    <div className="py-8 text-center text-xs text-ink-faint">暂无演职人员</div>
  )
}
