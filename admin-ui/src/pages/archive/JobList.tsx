import { useCallback, useEffect, useState, type ReactNode } from 'react'
import { Inbox } from 'lucide-react'
import { api, type ArchiveJob, type ArchiveJobStatus } from '../../api'
import { Badge, Card, EmptyState, Pagination } from '../../components/ui/primitives'
import { useQuery } from './shared'

export function JobList({ status, revision, children }: {
  status?: ArchiveJobStatus; revision: number; children: (job: ArchiveJob, reload: () => void) => ReactNode
}) {
  const [page, setPage] = useState(0)
  const limit = status === 'needs_confirmation' ? 5 : 20
  const read = useCallback((signal: AbortSignal) =>
    api.archive.jobs({ Status: status, Limit: limit, Offset: page * limit }, signal), [status, limit, page])
  const query = useQuery(read, revision)
  const total = query.data?.TotalRecordCount
  const pages = Math.ceil((total ?? 0) / limit)
  useEffect(() => {
    if (total !== undefined && page >= pages && page > 0) setPage(Math.max(0, pages - 1))
  }, [total, page, pages])
  if (!query.data) return query.status
  if (!total) return <Card><EmptyState icon={<Inbox />} title={status === 'needs_confirmation' ? '暂无待确认文件' : '没有匹配的归档记录'} /></Card>
  const pager = <Pagination page={page} totalPages={pages} total={total} onChange={setPage} />
  return <div className="space-y-3">
    {pages > 1 ? pager : <Badge>共 {total} 项</Badge>}
    {query.data.Items.map(job => <Card key={job.Id} className="space-y-3 p-4">{children(job, query.reload)}</Card>)}
    {pager}
  </div>
}
