import { useState } from 'react'
import type { MetadataIssueItem } from '../api'
import ItemDetailModal from '../components/ItemDetailModal'
import MetadataEditor from '../components/item-detail/MetadataEditor'
import { Button } from '../components/ui/button'
import { AlertBanner, Pagination } from '../components/ui/primitives'
import { invalidateViewCache } from '../lib/viewCache'
import MetadataBatchBar from './metadata-manager/MetadataBatchBar'
import MetadataIssueFilters from './metadata-manager/MetadataIssueFilters'
import MetadataIssueSummary from './metadata-manager/MetadataIssueSummary'
import MetadataIssueTable from './metadata-manager/MetadataIssueTable'
import { useMetadataIssues } from './metadata-manager/useMetadataIssues'
import { scrapeBadge } from './metadataIssues'

export default function MetadataManagerPage() {
  const [identifying, setIdentifying] = useState<MetadataIssueItem | null>(null)
  const [editingId, setEditingId] = useState<string | null>(null)
  const issues = useMetadataIssues(Boolean(identifying || editingId))
  const { busy, bulkResult, libraryError, error, loading, load, page, total, totalPages, setPage } = issues
  const currentIssue = identifying && issues.table.items.find(row => row.Id === identifying.Id)

  return (
    <div>
      <MetadataIssueSummary {...issues.summary} />

      {bulkResult && (
        <AlertBanner tone="error" action={bulkResult.retry && (
          <Button disabled={!!busy || loading} onClick={bulkResult.retry}>重试暂时失败项</Button>
        )}>{bulkResult.message}</AlertBanner>
      )}
      {libraryError && <AlertBanner tone="error">{libraryError}</AlertBanner>}
      {error && <AlertBanner tone="error">{error}</AlertBanner>}

      <MetadataIssueFilters {...issues.filters} />
      <MetadataBatchBar {...issues.batchBar} />
      <MetadataIssueTable {...issues.table} onEdit={setEditingId} onIdentify={setIdentifying} />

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
            invalidateViewCache(['page:media:', 'page:home', 'page:collections', 'page:metadata:'])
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
