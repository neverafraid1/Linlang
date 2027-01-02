import { useState } from 'react'
import { FolderPlus, Lock, LockOpen } from 'lucide-react'
import type { MetadataIssueItem } from '../api'
import ItemDetailModal from '../components/ItemDetailModal'
import MetadataEditor from '../components/item-detail/MetadataEditor'
import { Button, RefreshButton } from '../components/ui/button'
import { Input } from '../components/ui/input'
import { AlertBanner, Badge, Card, PageHeader, Pagination } from '../components/ui/primitives'
import { Select } from '../components/ui/select'
import { invalidateMediaMutationCaches } from '../lib/viewCache'
import MetadataIssueTable from './metadata-manager/MetadataIssueTable'
import { useMetadataIssues } from './metadata-manager/useMetadataIssues'
import { issueFilters, scrapeBadge, VIDEO_TYPE_OPTIONS } from './metadataIssues'

export default function MetadataManagerPage() {
  const [identifying, setIdentifying] = useState<MetadataIssueItem | null>(null)
  const [editingId, setEditingId] = useState<string | null>(null)
  const {
    libraryId, itemType, search, genre, studio, issueFilter, libraries, updateFilter,
    list, items, total, totalPages, page, setPage,
    selected, selectedCount, clearSelection, toggle, toggleAll,
    rowsCurrent, loading, hasLoaded, error, libraryError, load,
    busy, bulkResult, skipped, canRefresh, retryIssues, bulkRefresh, bulkLock, makeCollection,
  } = useMetadataIssues(Boolean(identifying || editingId))
  const currentIssue = identifying && items.find(row => row.Id === identifying.Id)

  return (
    <div>
      <PageHeader
        title="元数据"
        count={list.TotalRecordCount}
        actions={
          <div className="flex flex-wrap items-center gap-2">
            {rowsCurrent && list.PendingQueueCount > 0 && <Badge tone="accent">待刮削 {list.PendingQueueCount}</Badge>}
            {rowsCurrent && issueFilter !== 'needs_confirmation' && list.FailedCount > 0 && (
              <Button variant="ghost" size="sm" disabled={!!busy || loading} onClick={() => void retryIssues('failed')}>
                重试失败项
              </Button>
            )}
            {rowsCurrent && issueFilter === 'no_match' && list.NoMatchCount > 0 && (
              <Button variant="ghost" size="sm" disabled={!!busy || loading} onClick={() => void retryIssues('no_match')}>
                重试无结果项
              </Button>
            )}
            <RefreshButton spinning={loading} onClick={() => void load()} />
          </div>
        }
      />

      {bulkResult && (
        <AlertBanner tone="error" action={bulkResult.retry && (
          <Button disabled={!!busy || loading} onClick={bulkResult.retry}>重试暂时失败项</Button>
        )}>{bulkResult.message}</AlertBanner>
      )}
      {libraryError && <AlertBanner tone="error">{libraryError}</AlertBanner>}
      {error && <AlertBanner tone="error">{error}</AlertBanner>}

      <Card className="mb-4 p-3.5">
        <div className="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-5 gap-2.5">
          <Select
            value={libraryId}
            onValueChange={nextLibraryId => updateFilter({ libraryId: nextLibraryId })}
            options={[{ value: '', label: '全部媒体库' }, ...libraries.map(l => ({ value: l.Id, label: l.Name }))]}
          />
          <Select value={itemType} onValueChange={nextItemType => updateFilter({ itemType: nextItemType })} options={VIDEO_TYPE_OPTIONS} />
          <Input value={search} onChange={e => updateFilter({ search: e.target.value })} placeholder="搜索标题" />
          <Input value={genre} onChange={e => updateFilter({ genre: e.target.value })} placeholder="类型" />
          <Input value={studio} onChange={e => updateFilter({ studio: e.target.value })} placeholder="制片公司" />
        </div>
        <div className="mt-3 flex flex-wrap gap-1.5" role="group" aria-label="元数据问题">
          {issueFilters.map(({ value, label }) => (
            <Button
              key={value}
              variant={issueFilter === value ? 'primary' : 'ghost'}
              size="sm"
              className="rounded-full"
              aria-pressed={issueFilter === value}
              onClick={() => updateFilter({ issueFilter: value })}
            >
              {label}
            </Button>
          ))}
        </div>
      </Card>

      {selectedCount > 0 && (
        <div className="mb-4 flex flex-wrap items-center justify-between gap-2 rounded-xl border border-accent/25 bg-accent-soft px-4 py-2.5">
          <span className="text-xs font-semibold text-accent tabular-nums">
            已选 {selectedCount} 项{skipped > 0 && `，批量刷新将跳过 ${skipped} 项待确认条目`}
          </span>
          <div className="flex flex-wrap items-center gap-1.5">
            <RefreshButton onClick={() => void bulkRefresh(false)} disabled={!!busy || !canRefresh} />
            <Button variant="secondary" size="sm" disabled={!!busy || !canRefresh} onClick={() => void bulkRefresh(true)}>
              重新刮削
            </Button>
            <Button variant="secondary" size="sm" disabled={!!busy} onClick={() => void bulkLock(true)}>
              <Lock className="h-3.5 w-3.5" />
              锁定
            </Button>
            <Button variant="secondary" size="sm" disabled={!!busy} onClick={() => void bulkLock(false)}>
              <LockOpen className="h-3.5 w-3.5" />
              解锁
            </Button>
            <Button variant="secondary" size="sm" disabled={!!busy} onClick={() => void makeCollection()}>
              <FolderPlus className="h-3.5 w-3.5" />
              建合集
            </Button>
            <Button variant="ghost" size="sm" onClick={clearSelection}>
              取消选择
            </Button>
          </div>
        </div>
      )}

      <MetadataIssueTable
        items={items}
        selected={selected}
        selectedCount={selectedCount}
        toggle={toggle}
        toggleAll={toggleAll}
        rowsCurrent={rowsCurrent}
        loading={loading}
        hasLoaded={hasLoaded}
        onEdit={setEditingId}
        onIdentify={setIdentifying}
      />

      <Pagination
        page={page}
        totalPages={totalPages}
        total={total}
        disabled={loading}
        onChange={setPage}
      />

      {identifying && (
        <ItemDetailModal
          key={identifying.Id}
          itemId={identifying.Id}
          initialItem={identifying}
          initialTab="scrape"
          scrapeIssue={currentIssue ? scrapeBadge(currentIssue)?.detail : undefined}
          onClose={() => setIdentifying(null)}
          onRefresh={() => {
            invalidateMediaMutationCaches()
            void load()
          }}
        />
      )}
      {editingId && (
        <MetadataEditor key={editingId} itemId={editingId} onClose={() => setEditingId(null)} onSaved={() => void load()} />
      )}
    </div>
  )
}
