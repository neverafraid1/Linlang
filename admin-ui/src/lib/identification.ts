import type { AdminWsEvent, BaseItem, IdentificationPreview, RemoteSearchResult } from '../api'

export function metadataRefreshResult({ MessageType, Data }: AdminWsEvent) {
  if (MessageType !== 'MetadataRefreshCompleted' || !Data) return null
  const { ItemId, Status, Error } = Data
  if (Status !== 'Completed' && Status !== 'Failed') return null
  if (typeof ItemId !== 'string' && typeof ItemId !== 'number') return null
  return { id: String(ItemId), status: Status, error: typeof Error === 'string' ? Error : '' }
}

function formatIds(ids: Record<string, string>): string {
  return Object.entries(ids).map(([provider, id]) => `${provider} ${id}`).join(' · ') || '无'
}

function coordinates(year?: number, season?: number, episode?: number) {
  return [
    year != null && `${year} 年`,
    season != null && `第 ${season} 季`,
    episode != null && `第 ${episode} 集`,
  ].filter(Boolean).join(' · ')
}

export function identificationReview(
  target: Pick<BaseItem, 'Id' | 'Type'>,
  item: IdentificationPreview,
  choice: { candidate: RemoteSearchResult } | { manualIds: Record<string, string> },
) {
  if (item?.Id !== target.Id || item.Type !== target.Type
      || typeof item.LockData !== 'boolean' || !Array.isArray(item.LockedFields)
      || item.LockedFields.some(field => typeof field !== 'string' || !field.trim())) {
    throw new Error('无法核对条目或锁定状态，请刷新后重试。')
  }

  const candidate = 'candidate' in choice ? choice.candidate : undefined
  const providerIds = 'manualIds' in choice
    ? Object.fromEntries(Object.entries(choice.manualIds).filter(([, id]) => id.trim()).map(([key, id]) => [key, id.trim()]))
    : choice.candidate.ProviderIds
  if (!providerIds || !Object.keys(providerIds).length) throw new Error('没有可用于识别的外部 ID。')
  const seriesSearch = !!candidate && (item.Type === 'Episode' || item.Type === 'Season')
  const season = item.Type === 'Season' ? item.IndexNumber : item.ParentIndexNumber
  const episode = item.Type === 'Episode' ? item.IndexNumber : undefined
  const parsed = coordinates(item.ParsedYear, item.ParsedSeason, item.ParsedEpisode)
  const current = coordinates(item.ProductionYear, season, episode)
  const rows: [string, string][] = [
    ['当前条目', [item.Name, current].filter(Boolean).join(' · ')],
    [item.Type === 'Series' || item.Type === 'Season' ? '原目录' : '原文件', item.FileName || '未提供'],
    ['文件解析', parsed || '未解析出年份或季集编号'],
    ['当前 ID', formatIds(item.ProviderIds)],
  ]
  if (candidate) {
    rows.push([seriesSearch ? '候选剧集' : '候选条目', [candidate.Name, candidate.ProductionYear].filter(Boolean).join(' · ')])
  }
  rows.push([seriesSearch ? '剧集 ID' : '拟用 ID', formatIds(providerIds)])

  // The series search describes a show, not the selected season or episode.
  if (candidate && !seriesSearch) {
    const differences = [
      candidate.Name?.trim() && candidate.Name.trim() !== item.Name.trim() && '标题',
      candidate.ProductionYear != null && candidate.ProductionYear !== item.ProductionYear && '年份',
    ].filter(Boolean)
    if (differences.length) rows.push(['候选差异', differences.join('、')])
  }

  const locks = [item.LockData && '整项', ...item.LockedFields].filter(Boolean)
  rows.push(['已锁定', locks.join('、') || '无'])
  const scope = item.Type === 'Series'
    ? '将替换本剧的外部 ID，重置剧集目录及未锁定的季和单集 ID。'
    : seriesSearch
      ? '将按剧集 ID 和当前季集编号重新识别此条目。'
      : '将替换此条目的外部 ID。'
  return { rows, scope, locked: locks.length > 0, providerIds, searchResultType: seriesSearch ? 'Series' as const : undefined }
}
