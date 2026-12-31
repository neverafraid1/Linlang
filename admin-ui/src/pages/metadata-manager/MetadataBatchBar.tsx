import { FolderPlus, Lock, LockOpen } from 'lucide-react'
import { Button, RefreshButton } from '../../components/ui/button'
import type { MetadataIssues } from './useMetadataIssues'

export default function MetadataBatchBar({
  selectedCount, skipped, busy, canRefresh, bulkRefresh, bulkLock, makeCollection, clearSelection,
}: MetadataIssues['batchBar']) {
  if (!selectedCount) return null
  return (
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
  )
}
