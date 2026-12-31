import type {
  IdentificationPreview,
  MetadataIssuePage,
  MetadataIssueQuery,
  MetadataRetryRequest,
  MetadataRetryResult,
  ImageEntry,
  RemoteImage,
  RemoteSearchResult,
  BaseItem,
  ItemMetadataUpdate,
  VirtualEpisode,
  QueryResult,
  RemoteSubtitle,
  ItemCounts,
} from '../models/index.js'
import { readBody, requestJson, requestVoid, requestBytes, noBody, postBody, queryString } from '../transport.js'
import { currentUserId } from '../session.js'
import { encodePathSegment } from '../../lib/urls.js'
import { buildSubtitleUploadPayload } from '../../lib/subtitleUpload.js'

export const mediaClient = {
  getItemCounts: noBody<ItemCounts>('GET', '/Items/Counts'),

  async getItems(params: Record<string, string | number | boolean | undefined | null>, signal?: AbortSignal): Promise<QueryResult<BaseItem>> {
    return requestJson('GET', `/Items${queryString(params)}`, undefined, signal)
  },

  async getItem(id: string, fields?: string, signal?: AbortSignal): Promise<BaseItem> {
    return requestJson('GET', `/Users/${encodePathSegment(currentUserId())}/Items/${encodePathSegment(id)}${queryString({ Fields: fields })}`, undefined, signal)
  },

  async getUserViews(userId = currentUserId()): Promise<QueryResult<BaseItem>> {
    return requestJson('GET', `/Users/${encodePathSegment(userId)}/Views`)
  },

  async getLatestItems(userId = currentUserId(), params: Record<string, string | number | boolean | undefined | null> = {}): Promise<BaseItem[]> {
    return requestJson('GET', `/Users/${encodePathSegment(userId)}/Items/Latest${queryString(params)}`)
  },

  async getResumeItems(userId = currentUserId(), limit = 12, fields?: string): Promise<QueryResult<BaseItem>> {
    return requestJson('GET', `/Users/${encodePathSegment(userId)}/Items/Resume${queryString({ Limit: limit, Fields: fields })}`)
  },

  async getNextUp(userId = currentUserId(), limit = 12, fields?: string): Promise<QueryResult<BaseItem>> {
    return requestJson('GET', `/Shows/NextUp${queryString({ UserId: userId, Limit: limit, Fields: fields })}`)
  },

  async getVirtualEpisodes(
    kind: 'Missing' | 'Upcoming', seriesId: string, startIndex: number, limit: number,
  ): Promise<QueryResult<VirtualEpisode>> {
    if (!seriesId.trim()) throw new Error('缺少剧集 ID')
    const query = queryString({
      ParentId: seriesId, UserId: currentUserId(), StartIndex: startIndex, Limit: limit, EnableImages: false,
    })
    return requestJson('GET', `/Shows/${encodePathSegment(kind)}${query}`)
  },

  async getItemImages(id: string, signal?: AbortSignal): Promise<ImageEntry[]> {
    return requestJson('GET', `/Items/${encodePathSegment(id)}/Images`, undefined, signal)
  },

  async uploadItemImage(id: string, imageType: string, file: File | Blob) {
    return requestBytes('POST', `/Items/${encodePathSegment(id)}/Images/${encodePathSegment(imageType)}`, file, file.type || 'application/octet-stream')
  },

  async deleteItemImage(id: string, imageType: string, index?: number): Promise<void> {
    const suffix = index === undefined ? '' : `/${encodePathSegment(index)}`
    return requestVoid('DELETE', `/Items/${encodePathSegment(id)}/Images/${encodePathSegment(imageType)}${suffix}`)
  },

  getMetadataIssues(params: MetadataIssueQuery, signal?: AbortSignal) {
    return requestJson<MetadataIssuePage>('GET', `/Linlang/Metadata/Issues${queryString(params)}`, undefined, signal)
  },

  retryFailedMetadata: postBody<MetadataRetryRequest, MetadataRetryResult>('/Linlang/Metadata/RetryFailed'),

  async updateItemMetadata(id: string, item: ItemMetadataUpdate): Promise<void> {
    return requestVoid('POST', `/Items/${encodePathSegment(id)}`, item)
  },

  async probeItemMediaInfo(id: string): Promise<void> {
    return requestVoid('POST', `/Items/${encodePathSegment(id)}/Refresh${queryString({ ProbeOnly: true })}`)
  },

  // 刮削
  async refreshItemMetadata(id: string, replaceAll = false, recursive = false): Promise<void> {
    const mode = replaceAll ? 'FullRefresh' : 'Default'
    return requestVoid('POST', `/Items/${encodePathSegment(id)}/Refresh${queryString({
      Recursive: recursive,
      MetadataRefreshMode: mode,
      ImageRefreshMode: mode,
      ReplaceAllMetadata: replaceAll,
      ReplaceAllImages: replaceAll,
    })}`)
  },

  async searchRemote(
    itemType: 'Movie' | 'Series',
    name: string,
    year?: number,
    itemId?: string,
    searchProviderName?: string,
    signal?: AbortSignal,
  ) {
    const endpoint = itemType === 'Series' ? '/Items/RemoteSearch/Series' : '/Items/RemoteSearch/Movie'
    return requestJson<RemoteSearchResult[]>('POST', endpoint, {
      SearchInfo: { Name: name, Year: year, ItemId: itemId },
      SearchProviderName: searchProviderName || undefined,
      IncludeDisabledProviders: Boolean(searchProviderName),
    }, signal)
  },

  async getIdentificationPreview(id: string) {
    return requestJson<IdentificationPreview>('GET', `/Items/${encodePathSegment(id)}/MetadataEditor${queryString({ Fields: 'Identification' })}`)
  },

  async applySearchResult(
    id: string,
    providerIds: Record<string, string>,
    searchResultType?: 'Series',
  ): Promise<void> {
    return requestVoid('POST', `/Items/RemoteSearch/Apply/${encodePathSegment(id)}`, {
      ProviderIds: providerIds,
      SearchResultType: searchResultType,
    })
  },

  async getRemoteImages(id: string, imageType?: string, signal?: AbortSignal) {
    const params = queryString({ Type: imageType })
    return requestJson<{ Images: RemoteImage[]; TotalRecordCount: number }>('GET', `/Items/${encodePathSegment(id)}/RemoteImages${params}`, undefined, signal)
  },

  async downloadRemoteImage(id: string, url: string, imageType: string, providerName?: string): Promise<void> {
    return requestVoid('POST', `/Items/${encodePathSegment(id)}/RemoteImages/Download${queryString({
      Wait: true,
      Type: imageType,
      ProviderName: providerName,
      ImageUrl: url,
    })}`)
  },

  async searchRemoteSubtitles(id: string, language: string, signal?: AbortSignal): Promise<RemoteSubtitle[]> {
    return requestJson('GET', `/Items/${encodePathSegment(id)}/RemoteSearch/Subtitles/${encodePathSegment(language)}`, undefined, signal)
  },

  async downloadRemoteSubtitle(id: string, subtitleId: string): Promise<void> {
    return requestVoid('POST', `/Items/${encodePathSegment(id)}/RemoteSearch/Subtitles/${encodePathSegment(subtitleId)}`)
  },

  async uploadSubtitle(id: string, file: File, language = 'und'): Promise<void> {
    const bytes = new Uint8Array(await readBody(file.arrayBuffer()))
    const payload = buildSubtitleUploadPayload(file.name, bytes, language)
    return requestVoid('POST', `/Items/${encodePathSegment(id)}/Subtitles`, payload)
  },

  async deleteSubtitle(id: string, index: number): Promise<void> {
    return requestVoid('DELETE', `/Items/${encodePathSegment(id)}/Subtitles/${encodePathSegment(index)}`)
  },

  async setFavorite(id: string, favorite: boolean, userId = currentUserId()) {
    return requestVoid(favorite ? 'POST' : 'DELETE', `/Users/${encodePathSegment(userId)}/FavoriteItems/${encodePathSegment(id)}`)
  },

  async setPlayed(id: string, played: boolean, userId = currentUserId()) {
    return requestVoid(played ? 'POST' : 'DELETE', `/Users/${encodePathSegment(userId)}/PlayedItems/${encodePathSegment(id)}`)
  },
}
