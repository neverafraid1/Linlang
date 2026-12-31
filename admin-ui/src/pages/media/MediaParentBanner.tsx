import { Star } from 'lucide-react'
import type { BaseItem } from '../../api'
import type { DetailTab } from '../../components/ItemDetailModal'
import SafeImage from '../../components/SafeImage'
import { episodeTabs } from '../../components/VirtualEpisodes'
import { Button } from '../../components/ui/button'
import { itemImageUrl } from '../../lib/format'

interface MediaParentBannerProps {
  parentDetail: BaseItem
  openItemDetail: (item: BaseItem, tab: DetailTab) => void
}

export default function MediaParentBanner({ parentDetail, openItemDetail }: MediaParentBannerProps) {
  return (
    <section
      aria-label={`${parentDetail.Name}简介`}
      className="mb-6 flex flex-wrap items-start gap-5 border-b border-line pb-5"
    >
      <SafeImage
        src={
          parentDetail.ImageTags?.Primary
            ? itemImageUrl(parentDetail.Id, 'Primary', {
                tag: parentDetail.ImageTags.Primary,
                maxHeight: 300,
                quality: 85,
              })
            : null
        }
        alt={parentDetail.Name}
        className="h-44 w-28 shrink-0 rounded-lg border border-line object-cover bg-subtle"
        fallback={<div className="h-44 w-28 shrink-0 rounded-lg bg-subtle" />}
      />
      <div className="min-w-0 flex-1">
        <h2 className="text-xl font-bold text-ink">{parentDetail.Name}</h2>
        <div className="mt-1 flex items-center gap-3 text-xs text-ink-muted">
          {parentDetail.Type === 'BoxSet' && typeof parentDetail.ChildCount === 'number' && (
            <span>{parentDetail.ChildCount} 项</span>
          )}
          {parentDetail.ProductionYear && <span>{parentDetail.ProductionYear}</span>}
          {parentDetail.CommunityRating && (
            <span className="inline-flex items-center gap-1 text-accent">
              <Star className="h-3 w-3 fill-current" />
              {parentDetail.CommunityRating.toFixed(1)}
            </span>
          )}
        </div>
        {parentDetail.Overview && (
          <p className="mt-2.5 max-w-3xl whitespace-pre-wrap text-[13px] leading-relaxed text-ink-muted">
            {parentDetail.Overview}
          </p>
        )}
        {parentDetail.Type === 'Series' && (
          <div className="mt-3 flex flex-wrap gap-2">
            {episodeTabs.map(tab => (
              <Button key={tab.value} size="sm" onClick={() => openItemDetail(parentDetail, tab.value)}>
                {tab.label}
              </Button>
            ))}
          </div>
        )}
      </div>
    </section>
  )
}
