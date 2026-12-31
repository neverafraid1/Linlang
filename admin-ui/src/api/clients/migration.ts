import type {
  EmbyImportAccepted,
  EmbyImportJob,
  EmbyMigrationPreview,
  EmbyMigrationPreviewRequest,
  EmbyMigrationRequest,
} from '../models/index.js'
import { requestJson, requestVoid, postBody, queryString } from '../transport.js'
import { encodePathSegment } from '../../lib/urls.js'

export const migrationClient = {
  async previewEmbyMigration(serverUrl: string, apiKey: string): Promise<EmbyMigrationPreview> {
    return requestJson('POST', '/Linlang/Import/Emby/Preview', {
      ServerUrl: serverUrl,
      ApiKey: apiKey,
    } satisfies EmbyMigrationPreviewRequest)
  },

  importEmbyMigration: postBody<EmbyMigrationRequest, EmbyImportAccepted>('/Linlang/Import/Emby'),

  getEmbyImportJobs({ cursor, limit }: { cursor?: string; limit?: number } = {}): Promise<EmbyImportJob[]> {
    return requestJson('GET', `/Linlang/Import/Emby${queryString({ Limit: limit, Cursor: cursor })}`)
  },

  async cancelEmbyImportJob(id: EmbyImportJob['Id']): Promise<EmbyImportAccepted> {
    return requestJson('POST', `/Linlang/Import/Emby/${encodePathSegment(id)}/Cancel`)
  },

  async deleteEmbyImportJob(id: EmbyImportJob['Id']): Promise<void> {
    return requestVoid('DELETE', `/Linlang/Import/Emby/${encodePathSegment(id)}`)
  },
}
