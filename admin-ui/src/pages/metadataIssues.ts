import type { MetadataIssueFilter, MetadataIssueItem } from '../api'

export const VIDEO_TYPE_LABELS: Record<string, string> = {
  Movie: '电影',
  Series: '剧集',
  Season: '季',
  Episode: '单集',
}

export const VIDEO_TYPE_OPTIONS = [
  { value: '', label: '全部类型' },
  ...Object.entries(VIDEO_TYPE_LABELS).map(([value, label]) => ({ value, label })),
]

export const issueFilters: { value: MetadataIssueFilter; label: string }[] = [
  { value: 'all', label: '全部' },
  { value: 'needs_confirmation', label: '待确认' },
  { value: 'unmatched', label: '未匹配' },
  { value: 'no_match', label: '无结果' },
  { value: 'failed', label: '刮削失败' },
  { value: 'missing_overview', label: '缺简介' },
]

export function scrapeBadge(item: Pick<MetadataIssueItem, 'ScrapeStatus' | 'ScrapeError' | 'HasProviderId' | 'HasOverview'>) {
  if (item.ScrapeStatus === 'needs_confirmation') {
    return { tone: 'warning', label: '待确认', detail: item.ScrapeError || '存在多个可能匹配的条目，请手动识别' } as const
  }
  if (item.ScrapeStatus === 'failed') {
    return { tone: 'danger', label: '刮削失败', detail: item.ScrapeError || '请求失败，请检查元数据源设置' } as const
  }
  if (item.ScrapeStatus === 'no_match') {
    return { tone: 'warning', label: '无结果', detail: '未找到匹配结果，可手动识别' } as const
  }
  if (!item.HasProviderId) return { tone: 'neutral', label: '未匹配', detail: '' } as const
  if (!item.HasOverview) return { tone: 'neutral', label: '缺简介', detail: '' } as const
  return null
}
