import type { MouseEvent as ReactMouseEvent } from 'react'
import { Film, Layers, Star, Tv } from 'lucide-react'
import type { BaseItem } from '../../api'
import SafeImage from '../../components/SafeImage'
import { Badge, Card, EmptyState, LoadingState, Pagination } from '../../components/ui/primitives'
import { itemImageUrl } from '../../lib/format'
import { cn } from '../../lib/utils'
import { PAGE_SIZE, type Library } from './mediaViews'
import type { MediaBrowseResults } from './useMediaBrowseResults'
import type { MediaNavigation } from './useMediaNavigation'

function ItemCard({ item, onClick, onContextMenu }: {
  item: BaseItem
  onClick: () => void
  onContextMenu: (event: ReactMouseEvent<HTMLDivElement>) => void
}) {
  const hasPoster = item.ImageTags?.Primary
  const imgUrl = hasPoster
    ? itemImageUrl(item.Id, 'Primary', { tag: hasPoster, maxHeight: 320, quality: 85 })
    : null

  return (
    <div
      onClick={onClick}
      onContextMenu={onContextMenu}
      className="group cursor-pointer overflow-hidden rounded-xl border border-line bg-surface transition-all duration-150 hover:-translate-y-0.5 hover:border-accent hover:shadow-lg"
    >
      <div className="relative aspect-[2/3] overflow-hidden bg-subtle">
        <SafeImage
          src={imgUrl}
          alt={item.Name}
          className="h-full w-full object-cover"
          loading="lazy"
          fallback={
            <div className="flex h-full w-full flex-col items-center justify-center gap-2 p-3 text-center text-ink-faint">
              {item.Type === 'Series'
                ? <Tv className="h-6 w-6" />
                : item.Type === 'BoxSet'
                  ? <Layers className="h-6 w-6" />
                  : <Film className="h-6 w-6" />}
              <span className="line-clamp-2 text-xs">{item.Name}</span>
            </div>
          }
        />
        {item.CommunityRating && (
          <div className="absolute right-1.5 top-1.5 inline-flex items-center gap-0.5 rounded-md bg-slate-950/75 px-1.5 py-0.5 text-[11px] font-medium text-amber-300 backdrop-blur-xs tabular-nums">
            <Star className="h-2.5 w-2.5 fill-amber-300" />
            {item.CommunityRating.toFixed(1)}
          </div>
        )}
      </div>
      <div className="px-2.5 py-2">
        <div className="truncate text-[13px] font-medium text-ink">{item.Name}</div>
        <div className="mt-0.5 flex items-center gap-1.5 text-[11.5px] text-ink-faint tabular-nums">
          <span>
            {item.Type === 'BoxSet' && typeof item.ChildCount === 'number'
              ? `${item.ChildCount} 项`
              : (item.ProductionYear || '')}
          </span>
          {item.OfficialRating && <Badge className="px-1.5 py-0 text-[10px]">{item.OfficialRating}</Badge>}
        </div>
      </div>
    </div>
  )
}

interface GridActions {
  handleItemClick: (item: BaseItem, library?: Library) => void
  openContextMenu: (item: BaseItem, event: ReactMouseEvent<HTMLDivElement>, library?: Library) => void
}

function Cards({ items, library, handleItemClick, openContextMenu }: GridActions & { items: BaseItem[]; library?: Library }) {
  return (
    <div className="grid grid-cols-2 sm:grid-cols-3 md:grid-cols-5 lg:grid-cols-6 xl:grid-cols-7 gap-3.5">
      {items.map(item => (
        <ItemCard
          key={item.Id}
          item={item}
          onClick={() => handleItemClick(item, library)}
          onContextMenu={event => openContextMenu(item, event, library)}
        />
      ))}
    </div>
  )
}

interface MediaGridProps extends GridActions {
  view: MediaNavigation['view']
  results: MediaBrowseResults
  navigateToPage: (page: number) => void
}

export default function MediaGrid({ view, results, navigateToPage, ...actions }: MediaGridProps) {
  const { currentParent, activeLibrary, search, showLibrarySections, page } = view
  const {
    items, librarySections, total, totalPages, loading, canAct, hasVisibleContent, hasSnapshot,
    error, loadLibrarySectionPage,
  } = results

  if (error && !hasSnapshot) return null
  if (loading && !hasVisibleContent) return <LoadingState />
  if (!hasVisibleContent) {
    const title = showLibrarySections ? '媒体库为空' : search ? `无“${search}”相关结果` : '暂无媒体'
    return (
      <Card>
        <EmptyState icon={<Film className="h-5 w-5" />} title={title} />
      </Card>
    )
  }

  const className = cn('transition-opacity duration-150', !canAct && 'opacity-60 pointer-events-none')
  if (showLibrarySections) {
    return (
      <div className={cn('space-y-8', className)} inert={!canAct}>
        {librarySections
          .filter(section => section.items.length > 0)
          .map(section => (
            <section key={section.library.Id}>
              <div className="mb-3 flex items-center gap-2">
                <h2 className="text-[16px] font-semibold text-ink">{section.library.Name}</h2>
                <Badge>{section.total}</Badge>
              </div>
              <Cards items={section.items} library={section.library} {...actions} />
              <Pagination
                page={section.page}
                disabled={!canAct}
                totalPages={Math.ceil(section.total / PAGE_SIZE)}
                onChange={next => void loadLibrarySectionPage(section.library, next)}
              />
            </section>
          ))}
      </div>
    )
  }

  const title = currentParent?.detail.Name ?? activeLibrary?.Name ?? '全部媒体库'
  return (
    <div className={className} inert={!canAct}>
      <div className="mb-3 flex items-center gap-2 text-xs text-ink-muted">
        <span className="font-medium text-ink">{title}</span>
        <Badge>{total}</Badge>
        {search && <span>· {search}</span>}
      </div>
      <Cards items={items} {...actions} />
      <Pagination page={page} totalPages={totalPages} total={total} disabled={!canAct} onChange={navigateToPage} />
    </div>
  )
}
