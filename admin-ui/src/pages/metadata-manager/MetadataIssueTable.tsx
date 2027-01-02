import { Lock, PenLine, Search } from 'lucide-react'
import type { MetadataIssueItem } from '../../api'
import ItemThumbnail from '../../components/ItemThumbnail'
import { itemIsLocked } from '../../components/item-detail/metadataForm'
import { Button } from '../../components/ui/button'
import { Badge, Card, EmptyState, LoadingState } from '../../components/ui/primitives'
import { cn } from '../../lib/utils'
import { scrapeBadge, VIDEO_TYPE_LABELS } from '../metadataIssues'

function ScrapeStatus({ item }: { item: MetadataIssueItem }) {
  const badge = scrapeBadge(item)
  const locked = itemIsLocked(item)
  return (
    <div className="min-w-24 max-w-64 space-y-1">
      <div className="flex flex-wrap gap-1">
        {badge && <Badge tone={badge.tone}>{badge.label}</Badge>}
        {locked && <Badge tone="warning"><Lock className="h-3 w-3" />已锁定</Badge>}
        {!locked && !badge && <span className="text-xs text-ink-faint">可更新</span>}
      </div>
      {badge?.detail && (
        <div title={badge.detail} className="line-clamp-3 text-xs text-ink-muted [overflow-wrap:anywhere]">{badge.detail}</div>
      )}
    </div>
  )
}

interface MetadataIssueTableProps {
  items: MetadataIssueItem[]
  selected: ReadonlySet<string>
  selectedCount: number
  toggle: (id: string) => void
  toggleAll: (checked: boolean) => void
  rowsCurrent: boolean
  loading: boolean
  hasLoaded: boolean
  onEdit: (id: string) => void
  onIdentify: (item: MetadataIssueItem) => void
}

export default function MetadataIssueTable({
  items, selected, selectedCount, toggle, toggleAll, rowsCurrent, loading, hasLoaded, onEdit, onIdentify,
}: MetadataIssueTableProps) {
  return (
    <Card className="overflow-hidden">
      {loading && !hasLoaded ? (
        <LoadingState />
      ) : items.length === 0 ? (
        <EmptyState icon={<PenLine className="h-5 w-5" />} title="无匹配媒体" />
      ) : (
        <div className={cn('overflow-x-auto transition-opacity duration-150', (loading || !rowsCurrent) && 'opacity-60 pointer-events-none')}>
          <table className="w-full table-fixed border-collapse text-left md:table-auto">
            <thead>
              <tr className="border-b border-line text-xs font-semibold text-ink-faint">
                <th className="w-10 px-4 py-3">
                  <input
                    type="checkbox"
                    className="h-4 w-4 accent-sky-500"
                    disabled={!rowsCurrent || loading}
                    checked={items.length > 0 && selectedCount === items.length}
                    onChange={e => toggleAll(e.target.checked)}
                  />
                </th>
                <th className="px-2 py-3 md:px-4">媒体</th>
                <th className="hidden px-4 py-3 md:table-cell">类型</th>
                <th className="hidden px-4 py-3 md:table-cell">年份</th>
                <th className="hidden px-4 py-3 md:table-cell">来源 ID</th>
                <th className="hidden px-4 py-3 md:table-cell">状态</th>
                <th className="w-20 px-2 py-3 md:w-auto md:px-4">操作</th>
              </tr>
            </thead>
            <tbody className="divide-y divide-line text-[13.5px]">
              {items.map(item => (
                <tr
                  key={item.Id}
                  onClick={() => onEdit(item.Id)}
                  className="cursor-pointer transition-colors hover:bg-subtle/60"
                >
                  <td className="px-4 py-2.5" onClick={e => e.stopPropagation()}>
                    <input
                      type="checkbox"
                      className="h-4 w-4 accent-sky-500"
                      disabled={!rowsCurrent || loading}
                      checked={rowsCurrent && selected.has(item.Id)}
                      onChange={() => toggle(item.Id)}
                    />
                  </td>
                  <td className="px-2 py-2.5 md:px-4">
                    <div className="flex items-center gap-3 md:min-w-[200px]">
                      <ItemThumbnail item={item} compact />
                      <div className="min-w-0">
                        <div className="font-medium text-ink truncate max-w-[340px]">{item.Name}</div>
                        <div className="hidden text-xs text-ink-faint truncate max-w-[340px] md:block">
                          {item.SeriesName || item.Overview || '-'}
                        </div>
                        <div className="text-xs text-ink-faint md:hidden">
                          {[VIDEO_TYPE_LABELS[item.Type] || item.Type, item.ProductionYear].filter(Boolean).join(' · ')}
                        </div>
                      </div>
                    </div>
                    <div className="mt-2 md:hidden"><ScrapeStatus item={item} /></div>
                  </td>
                  <td className="hidden px-4 py-2.5 text-xs text-ink-muted md:table-cell">{VIDEO_TYPE_LABELS[item.Type] || item.Type}</td>
                  <td className="hidden px-4 py-2.5 text-xs text-ink-muted tabular-nums md:table-cell">{item.ProductionYear || '-'}</td>
                  <td className="hidden px-4 py-2.5 font-mono text-xs text-ink-faint md:table-cell">
                    {item.ProviderIds.Tmdb || item.ProviderIds.Tvdb || item.ProviderIds.Imdb || item.ProviderIds.Bangumi || '-'}
                  </td>
                  <td className="hidden px-4 py-2.5 md:table-cell">
                    <ScrapeStatus item={item} />
                  </td>
                  <td className="px-2 py-2.5 md:px-4" onClick={event => event.stopPropagation()}>
                    <Button
                      variant="ghost"
                      size="sm"
                      disabled={!rowsCurrent || loading}
                      onClick={() => onIdentify(item)}
                      aria-label={`识别 ${item.Name}`}
                    >
                      <Search className="h-3.5 w-3.5" />
                      识别
                    </Button>
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
    </Card>
  )
}
