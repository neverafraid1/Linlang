import type {
  ArchiveClearJobsQuery, ArchiveClearJobsResult, ArchiveDiscoveryResult, ArchiveDryRunItem,
  ArchiveDryRunRequest, ArchiveJobPage, ArchiveJobsQuery, ArchiveNamingPreview,
  ArchiveNamingPreviewRequest, ArchiveNamingRule, ArchiveQualityProfile, ArchiveResolveRequest,
  ArchiveSymediaImportReport, ArchiveSymediaImportRequest, ArchiveTask,
  UpsertArchiveNamingRuleRequest, UpsertArchiveQualityProfileRequest, UpsertArchiveTaskRequest,
} from '../generated'
import { postBody, queryString, requestJson, requestVoid } from '../transport.js'
import { encodePathSegment } from '../../lib/urls.js'

const root = '/Linlang/Archive'
const taskPath = (id: string) => `${root}/Tasks/${encodePathSegment(id)}`
const triggerPath = (id: string) => `${taskPath(id)}/Trigger`

function resource<View, Input>(collection: string) {
  const path = `${root}/${collection}`
  const item = (id: string) => `${path}/${encodePathSegment(id)}`
  return {
    list: (signal?: AbortSignal) => requestJson<View[]>('GET', path, undefined, signal),
    get: (id: string) => requestJson<View>('GET', item(id)),
    create: postBody<Input, View>(path),
    update: (id: string, body: Input) => requestJson<View>('PUT', item(id), body),
    remove: (id: string) => requestVoid('DELETE', item(id)),
  }
}

export const archiveClient = {
  tasks: resource<ArchiveTask, UpsertArchiveTaskRequest>('Tasks'),
  qualityProfiles: resource<ArchiveQualityProfile, UpsertArchiveQualityProfileRequest>('QualityProfiles'),
  namingRules: resource<ArchiveNamingRule, UpsertArchiveNamingRuleRequest>('NamingRules'),
  dryRun: (id: string, body: ArchiveDryRunRequest = {}, signal?: AbortSignal) =>
    requestJson<ArchiveDryRunItem[]>('POST', `${taskPath(id)}/DryRun`, body, signal),
  run: (id: string) => requestJson<ArchiveDiscoveryResult>('POST', `${taskPath(id)}/Run`),
  triggerPath,
  preview: (body: ArchiveNamingPreviewRequest, signal?: AbortSignal) =>
    requestJson<ArchiveNamingPreview>('POST', `${root}/NamingRules/Preview`, body, signal),
  importSymedia: postBody<ArchiveSymediaImportRequest, ArchiveSymediaImportReport>(`${root}/ImportSymedia`),
  jobs: (query: ArchiveJobsQuery = {}, signal?: AbortSignal) =>
    requestJson<ArchiveJobPage>('GET', `${root}/Jobs${queryString(query)}`, undefined, signal),
  clearJobs: (includeFailed: boolean) => requestJson<ArchiveClearJobsResult>(
    'DELETE', `${root}/Jobs${queryString({ include_failed: includeFailed } satisfies ArchiveClearJobsQuery)}`,
  ),
  resolve: (id: string, body: ArchiveResolveRequest) =>
    requestVoid('POST', `${root}/Jobs/${encodePathSegment(id)}/Resolve`, body),
}
