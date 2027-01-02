import type {
  CreateExternalListRequest,
  ExternalListListResponse,
  ExternalListPresetsResponse,
  ExternalListSyncResponse,
  SmartCollectionSyncResponse,
  UpdateExternalListRequest,
  UpsertVirtualLibraryRequest,
  VirtualLibraryListResponse,
  VirtualLibraryTemplatesResponse,
  VirtualLibraryPreviewRequest,
  VirtualLibraryPreviewResponse,
  VirtualLibraryDto,
  ExternalListDto,
  Library,
  MediaPathInfo,
} from '../models/index.js'
import type { LibraryOptions } from '../../types/library'
import { requestJson, requestVoid, noBody, postBody, queryString } from '../transport.js'
import { encodePathSegment } from '../../lib/urls.js'

export const librariesClient = {
  // 媒体库
  getLibraries: noBody<{ Items: Library[] }>('GET', '/Library/VirtualFolders/Query'),

  getLibraryDefaults(collection: string, signal?: AbortSignal) {
    return requestJson<{ DefaultLibraryOptions: LibraryOptions }>('GET',
      `/Libraries/AvailableOptions${queryString({ LibraryContentType: collection })}`, undefined, signal)
  },

  async createLibrary(name: string, collectionType: string, paths: string[], libraryOptions?: LibraryOptions) {
    return requestVoid('POST', '/Library/VirtualFolders', {
      Name: name, CollectionType: collectionType, Paths: paths,
      RefreshLibrary: true,
      LibraryOptions: libraryOptions || {},
    })
  },

  async deleteLibrary(id: string) {
    return requestVoid('DELETE', `/Library/VirtualFolders${queryString({ Id: id })}`)
  },

  async renameLibrary(id: string, newName: string) {
    return requestVoid('POST', '/Library/VirtualFolders/Name', { Id: id, NewName: newName })
  },

  async updateLibraryOptions(id: string, options: Record<string, unknown>, expected: Partial<LibraryOptions>) {
    const { PathInfos, ...snapshot } = expected
    return requestVoid('POST', '/Library/VirtualFolders/LibraryOptions', {
      Id: id, LibraryOptions: options, ExpectedLibraryOptions: snapshot,
    })
  },

  async addLibraryPath(id: string, pathInfo: MediaPathInfo, refreshLibrary = true): Promise<void> {
    return requestVoid('POST', '/Library/VirtualFolders/Paths', {
      Id: id,
      Path: pathInfo.Path,
      PathInfo: pathInfo,
      RefreshLibrary: refreshLibrary,
    })
  },

  async updateLibraryPath(id: string, pathInfo: MediaPathInfo): Promise<void> {
    return requestVoid('POST', '/Library/VirtualFolders/Paths/Update', { Id: id, PathInfo: pathInfo })
  },

  async removeLibraryPath(id: string, path: string, refreshLibrary = true): Promise<void> {
    return requestVoid('POST', '/Library/VirtualFolders/Paths/Delete', {
      Id: id,
      Path: path,
      RefreshLibrary: refreshLibrary,
    })
  },

  async refreshLibrary(directory?: string, libraryId?: string) {
    const params = new URLSearchParams()
    if (directory) params.set('Directory', directory)
    if (libraryId) params.set('LibraryId', libraryId)
    const query = params.size > 0 ? `?${params.toString()}` : ''
    return requestVoid('POST', `/Library/Refresh${query}`)
  },

  // 虚拟媒体库
  getVirtualLibraries: noBody<VirtualLibraryListResponse>('GET', '/Linlang/VirtualLibraries'),

  getVirtualLibraryTemplates: noBody<VirtualLibraryTemplatesResponse>('GET', '/Linlang/VirtualLibraries/Templates'),

  createVirtualLibrary: postBody<UpsertVirtualLibraryRequest, VirtualLibraryDto>('/Linlang/VirtualLibraries'),

  async updateVirtualLibrary(id: string, payload: UpsertVirtualLibraryRequest): Promise<VirtualLibraryDto> {
    return requestJson('PUT', `/Linlang/VirtualLibraries/${encodePathSegment(id)}`, payload)
  },

  async deleteVirtualLibrary(id: string): Promise<void> {
    return requestVoid('DELETE', `/Linlang/VirtualLibraries/${encodePathSegment(id)}`)
  },

  async syncSmartCollection(id: string): Promise<SmartCollectionSyncResponse> {
    return requestJson('POST', `/Linlang/VirtualLibraries/${encodePathSegment(id)}/Sync`)
  },

  previewVirtualLibrary: postBody<VirtualLibraryPreviewRequest, VirtualLibraryPreviewResponse>('/Linlang/VirtualLibraries/Preview'),

  // 外部榜单
  getExternalLists: noBody<ExternalListListResponse>('GET', '/Linlang/ExternalLists'),

  getExternalListPresets: noBody<ExternalListPresetsResponse>('GET', '/Linlang/ExternalLists/Presets'),

  createExternalList: postBody<CreateExternalListRequest, ExternalListDto>('/Linlang/ExternalLists'),

  async updateExternalList(id: string, payload: UpdateExternalListRequest): Promise<ExternalListDto> {
    return requestJson('PUT', `/Linlang/ExternalLists/${encodePathSegment(id)}`, payload)
  },

  async deleteExternalList(id: string, deleteTarget?: boolean): Promise<void> {
    return requestVoid(
      'DELETE',
      `/Linlang/ExternalLists/${encodePathSegment(id)}${queryString({ DeleteTarget: deleteTarget })}`,
    )
  },

  async syncExternalList(id: string): Promise<ExternalListSyncResponse> {
    return requestJson('POST', `/Linlang/ExternalLists/${encodePathSegment(id)}/Sync`)
  },
}
