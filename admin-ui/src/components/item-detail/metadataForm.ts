import type { BaseItem, ItemMetadataUpdate } from '../../api'

function splitList(value: string) {
  return value.split(',').map(part => part.trim()).filter(Boolean)
}

function joinNames(value: unknown): string {
  if (!Array.isArray(value)) return ''
  return value
    .map(entry => (typeof entry === 'string' ? entry : String((entry as { Name?: string }).Name || '')))
    .filter(Boolean)
    .join(', ')
}

export function itemIsLocked(item: Pick<BaseItem, 'LockData' | 'LockedFields'>) {
  return item.LockData === true || Boolean(item.LockedFields?.length)
}

export function metadataForm(item: BaseItem) {
  return {
    Name: item.Name,
    OriginalTitle: item.OriginalTitle ?? '',
    SortName: item.SortName ?? '',
    ProductionYear: item.ProductionYear ?? null,
    CommunityRating: item.CommunityRating ?? null,
    OfficialRating: item.OfficialRating ?? '',
    Tagline: item.Tagline ?? item.TagLine ?? item.Taglines?.[0] ?? '',
    Overview: item.Overview ?? '',
    genresText: joinNames(item.Genres),
    tagsText: joinNames(item.Tags),
    providerIdsText: JSON.stringify(item.ProviderIds ?? {}, null, 2),
    locked: itemIsLocked(item),
  }
}

export type MetadataForm = ReturnType<typeof metadataForm>

function parseProviderIds(text: string): Record<string, string> {
  let parsed: unknown
  try {
    parsed = JSON.parse(text.trim() || '{}')
  } catch {
    throw new Error('Provider IDs 必须是有效的 JSON 对象')
  }
  if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)
    || Object.values(parsed).some(value => typeof value !== 'string')) {
    throw new Error('Provider IDs 必须是值为字符串的 JSON 对象')
  }
  return parsed as Record<string, string>
}

export function metadataChanges(original: MetadataForm, item: MetadataForm): ItemMetadataUpdate {
  const payload: ItemMetadataUpdate = {}
  if (item.Name !== original.Name) payload.Name = item.Name
  if (item.OriginalTitle !== original.OriginalTitle) payload.OriginalTitle = item.OriginalTitle
  if (item.SortName !== original.SortName) payload.SortName = item.SortName
  if (item.ProductionYear !== original.ProductionYear) payload.ProductionYear = item.ProductionYear
  if (item.CommunityRating !== original.CommunityRating) payload.CommunityRating = item.CommunityRating
  if (item.OfficialRating !== original.OfficialRating) payload.OfficialRating = item.OfficialRating
  if (item.Tagline !== original.Tagline) {
    payload.Tagline = item.Tagline
    payload.Taglines = item.Tagline ? [item.Tagline] : []
  }
  if (item.Overview !== original.Overview) payload.Overview = item.Overview
  if (item.genresText !== original.genresText) payload.Genres = splitList(item.genresText)
  if (item.tagsText !== original.tagsText) payload.Tags = splitList(item.tagsText)
  if (item.providerIdsText !== original.providerIdsText) payload.ProviderIds = parseProviderIds(item.providerIdsText)
  if (item.locked !== original.locked) {
    payload.LockData = item.locked
    if (!item.locked) payload.LockedFields = []
  }
  return payload
}
