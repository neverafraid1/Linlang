import { Button, RefreshButton } from '../../components/ui/button'
import { Badge, PageHeader } from '../../components/ui/primitives'
import type { MetadataIssues } from './useMetadataIssues'

export default function MetadataIssueSummary({
  list, issueFilter, rowsCurrent, loading, load, busy, retryIssues,
}: MetadataIssues['summary']) {
  return (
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
  )
}
