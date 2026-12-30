import { useCallback } from 'react'
import { api } from '../api'
import { PAGE_SIZE, useCachedPage } from '../lib/useCachedPage'
import { Button } from './ui/button'
import { AlertBanner, LoadingState, Pagination } from './ui/primitives'

export const episodeTabs = [
  { value: 'missing', kind: 'Missing', label: '已播缺集' },
  { value: 'upcoming', kind: 'Upcoming', label: '即将播出' },
] as const

type EpisodeTab = typeof episodeTabs[number]

export default function VirtualEpisodes({ seriesId, tab }: { seriesId: string; tab: EpisodeTab }) {
  const fetchPage = useCallback(
    (start: number, limit: number) => api.getVirtualEpisodes(tab.kind, seriesId, start, limit),
    [seriesId, tab.kind],
  )
  const { items, page, total, loading, error, load } = useCachedPage({
    cacheKey: `page:media:episodes:${api.getCurrentUserId()}:${seriesId}:${tab.kind}`,
    fetchPage,
  })

  if (error) {
    return (
      <AlertBanner action={<Button size="sm" onClick={() => load(page)}>重试</Button>}>
        {error}
      </AlertBanner>
    )
  }
  if (loading) return <LoadingState />

  return (
    <div>
      <div className="flex flex-wrap items-center justify-between gap-2 text-xs text-ink-muted">
        <span>仅列出远端目录中已有播出日期、且本地未收录的单集。</span>
        {total > 0 && <span className="tabular-nums">共 {total} 集</span>}
      </div>
      {total === 0 ? (
        <p className="py-10 text-center text-sm text-ink-muted">
          {tab.kind === 'Missing' ? '暂无已知缺集' : '暂无已知将播单集'}
        </p>
      ) : (
        <ol className="mt-2 divide-y divide-line">
          {items.map(episode => (
            <li key={`${episode.ParentIndexNumber}-${episode.IndexNumber}`} className="py-3">
              <div className="flex flex-wrap items-baseline gap-x-3 gap-y-1 text-[13px]">
                <span className="font-medium text-accent tabular-nums">
                  第 {episode.ParentIndexNumber} 季 · 第 {episode.IndexNumber} 集
                </span>
                {episode.Name && <span className="break-words font-medium text-ink">{episode.Name}</span>}
                <time dateTime={episode.PremiereDate} className="ml-auto text-xs text-ink-muted tabular-nums">
                  {episode.PremiereDate.slice(0, 10)}
                </time>
              </div>
              {episode.Overview && <p className="mt-1.5 text-xs leading-relaxed text-ink-muted">{episode.Overview}</p>}
            </li>
          ))}
        </ol>
      )}
      <Pagination page={page} totalPages={Math.ceil(total / PAGE_SIZE)} onChange={load} />
    </div>
  )
}
