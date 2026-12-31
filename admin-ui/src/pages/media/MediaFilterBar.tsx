import { ArrowDown, ArrowUp, ChevronRight, X } from 'lucide-react'
import { Button } from '../../components/ui/button'
import { Input } from '../../components/ui/input'
import { Select } from '../../components/ui/select'
import type { MediaNavigation } from './useMediaNavigation'

const SORT_OPTIONS = [
  { value: 'SortName', label: '名称' },
  { value: 'DateCreated', label: '添加时间' },
  { value: 'PremiereDate', label: '上映日期' },
  { value: 'CommunityRating', label: '评分' },
  { value: 'ProductionYear', label: '年份' },
]

const BOXSET_SORT_OPTIONS = [
  { value: 'Default', label: '默认顺序' },
  ...SORT_OPTIONS,
]

export default function MediaFilterBar({
  currentParent, isBoxSetParent, sortBy, setSortBy, sortOrder, setSortOrder,
  search, searchInput, setSearchInput, handleSearch, clearSearch,
}: MediaNavigation['filters']) {
  return (
    <div className="mb-4 flex flex-wrap items-center gap-2">
      {(!currentParent || isBoxSetParent) && (
        <>
          <div className="w-36">
            <Select
              value={sortBy}
              onValueChange={setSortBy}
              options={isBoxSetParent ? BOXSET_SORT_OPTIONS : SORT_OPTIONS}
            />
          </div>
          {(!isBoxSetParent || sortBy !== 'Default') && (
            <Button
              variant="secondary"
              size="icon"
              onClick={() => setSortOrder(o => (o === 'Ascending' ? 'Descending' : 'Ascending'))}
              title={sortOrder === 'Ascending' ? '升序' : '降序'}
            >
              {sortOrder === 'Ascending' ? <ArrowUp className="h-4 w-4" /> : <ArrowDown className="h-4 w-4" />}
            </Button>
          )}
        </>
      )}

      <form onSubmit={handleSearch} className="ml-auto flex items-center gap-2">
        <div className="relative w-52">
          <Input
            value={searchInput}
            onChange={e => setSearchInput(e.target.value)}
            placeholder="筛选当前视图..."
            className="pr-8"
          />
          {(searchInput || search) && (
            <button
              type="button"
              aria-label="清空"
              onClick={clearSearch}
              className="absolute right-2 top-1/2 -translate-y-1/2 text-ink-faint hover:text-ink"
            >
              <X className="h-3.5 w-3.5" />
            </button>
          )}
        </div>
        <Button type="submit" variant="secondary" size="sm">搜索</Button>
      </form>
    </div>
  )
}

interface BreadcrumbProps {
  activeLibrary: MediaNavigation['view']['activeLibrary']
  navigation: MediaNavigation['navigation']
  entryOrigin: string | null
  goToNavigationIndex: (index: number) => void
}

export function MediaBreadcrumbs({ activeLibrary, navigation, entryOrigin, goToNavigationIndex }: BreadcrumbProps) {
  if (!activeLibrary && !navigation.length) return null
  return (
    <div className="mb-4 flex flex-wrap items-center gap-1 text-xs">
      <Button variant="ghost" size="sm" onClick={() => goToNavigationIndex(-1)}>
        {activeLibrary?.Name || (entryOrigin === 'home' ? '首页' : '全部媒体库')}
      </Button>
      {navigation.map((node, index) => (
        <span key={node.Id} className="inline-flex items-center gap-1">
          <ChevronRight className="h-3.5 w-3.5 text-ink-faint" />
          <Button
            variant="ghost"
            size="sm"
            disabled={index === navigation.length - 1}
            onClick={() => goToNavigationIndex(index)}
          >
            {node.detail.Name}
          </Button>
        </span>
      ))}
    </div>
  )
}
