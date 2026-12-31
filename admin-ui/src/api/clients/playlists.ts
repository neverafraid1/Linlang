import type { BaseItem, QueryResult, Playlist } from '../models/index.js'
import { requestJson, requestVoid, queryString } from '../transport.js'
import { currentUserId } from '../session.js'
import { encodePathSegment } from '../../lib/urls.js'
import { mediaClient } from './media.js'

export const playlistsClient = {
  async addPlaylistItems(playlistId: string, itemIds: string[], userId = currentUserId()) {
    return requestVoid('POST', `/Playlists/${encodePathSegment(playlistId)}/Items${queryString({ Ids: itemIds.join(','), UserId: userId })}`)
  },

  async getPlaylists(startIndex = 0, limit = 50): Promise<QueryResult<Playlist>> {
    const result = await mediaClient.getItems({
      IncludeItemTypes: 'Playlist', Recursive: true, SortBy: 'SortName', StartIndex: startIndex, Limit: limit,
    })
    return result as QueryResult<Playlist>
  },

  async getPlaylistItems(id: string, startIndex = 0, limit = 50): Promise<QueryResult<BaseItem>> {
    return requestJson('GET', `/Playlists/${encodePathSegment(id)}/Items${queryString({ StartIndex: startIndex, Limit: limit })}`)
  },

  async createPlaylist(name: string, mediaType = 'Video') {
    return requestJson<{ Id?: string }>('POST', `/Playlists${queryString({
      Name: name,
      MediaType: mediaType,
      UserId: currentUserId(),
    })}`)
  },

  async deletePlaylist(id: string) {
    return requestVoid('POST', `/Items/${encodePathSegment(id)}/Delete`)
  },

  async removePlaylistItems(id: string, entryIds: string[]) {
    return requestVoid('DELETE', `/Playlists/${encodePathSegment(id)}/Items${queryString({ EntryIds: entryIds.join(',') })}`)
  },

  async createCollection(name: string, itemIds: string[], isLocked = false) {
    return requestJson<{ Id: string }>('POST', `/Collections${queryString({ Name: name, Ids: itemIds.join(','), IsLocked: isLocked })}`)
  },

  async getCollections(startIndex = 0, limit = 50): Promise<QueryResult<BaseItem>> {
    return mediaClient.getItems({
      UserId: currentUserId(),
      IncludeItemTypes: 'BoxSet',
      Recursive: true,
      Fields: 'ProviderIds,Overview,ChildCount,CanDelete,LinlangIsPrivateCollection',
      SortBy: 'SortName',
      StartIndex: startIndex,
      Limit: limit,
    })
  },

  async getCollectionItems(id: string, startIndex = 0, limit = 50): Promise<QueryResult<BaseItem>> {
    return mediaClient.getItems({
      UserId: currentUserId(), ParentId: id, Recursive: false, SortBy: 'SortName',
      StartIndex: startIndex, Limit: limit, Fields: 'RunTimeTicks,ImageTags',
    })
  },

  async addCollectionItems(id: string, itemIds: string[]) {
    return requestVoid('POST', `/Collections/${encodePathSegment(id)}/Items${queryString({ Ids: itemIds.join(',') })}`)
  },

  async removeCollectionItems(id: string, itemIds: string[]) {
    return requestVoid('DELETE', `/Collections/${encodePathSegment(id)}/Items${queryString({ Ids: itemIds.join(',') })}`)
  },

  async deleteCollection(id: string) {
    return requestVoid('DELETE', `/Items/${encodePathSegment(id)}`)
  },
}
