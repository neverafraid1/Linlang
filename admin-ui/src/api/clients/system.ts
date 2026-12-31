import type {
  BackgroundTriggerResponse,
  SystemHealthReport,
  BackupFile,
  BackupListResponse,
  BackupStatus,
  EnhancementsPayload,
  MetadataProviderSettings,
  UpdateMetadataProviderSettingsPayload,
  UploadedBackup,
  SystemInfo,
  ScheduledTask,
  LogFile,
  ActivityEntry,
  ServerConfiguration,
  LocalizationOption,
  LocalizationCountry,
  EnhancementsPatch,
  QueryResult,
} from '../models/index.js'
import { authenticatedFetch, readBody, requestJson, requestVoid, noBody, postBody, queryString } from '../transport.js'
import { encodePathSegment } from '../../lib/urls.js'

export const systemClient = {
  // 系统
  getSystemInfo: noBody<SystemInfo>('GET', '/System/Info'),
  getSystemHealth: noBody<SystemHealthReport>('GET', '/Linlang/System/Health'),

  // 计划任务
  getScheduledTasks: noBody<ScheduledTask[]>('GET', '/ScheduledTasks'),

  async getScheduledTask(id: string) {
    return requestJson<ScheduledTask>('GET', `/ScheduledTasks/${encodePathSegment(id)}`)
  },

  async runTask(id: string) {
    return requestVoid('POST', `/ScheduledTasks/Running/${encodePathSegment(id)}`)
  },

  async stopTask(id: string) {
    return requestVoid('DELETE', `/ScheduledTasks/Running/${encodePathSegment(id)}`)
  },

  async updateTaskTriggers(id: string, triggers: NonNullable<ScheduledTask['Triggers']>) {
    return requestVoid('POST', `/ScheduledTasks/${encodePathSegment(id)}/Triggers`, triggers)
  },

  // 日志
  async getLogs(signal?: AbortSignal): Promise<QueryResult<LogFile> & { serverTime?: number }> {
    const { res, generation } = await authenticatedFetch('/System/Logs/Query', { method: 'GET', signal })
    const serverTime = Date.parse(res.headers.get('Date') ?? '')
    const files = await readBody(res.json() as Promise<QueryResult<LogFile>>, generation)
    return { ...files, serverTime: Number.isFinite(serverTime) ? serverTime : undefined }
  },

  async getLogLines(
    name: string,
    start: number,
    limit: number,
    signal?: AbortSignal,
    tail = false,
  ): Promise<QueryResult<string>> {
    return requestJson('GET', `/System/Logs/${encodePathSegment(name)}/Lines${queryString({
      StartIndex: tail ? undefined : start,
      Limit: limit,
      Tail: tail ? true : undefined,
    })}`, undefined, signal)
  },

  // 文件浏览器
  async getDirectoryContents(path: string): Promise<{ Name: string; Path: string; Type: 'Directory' | 'File' }[]> {
    return requestJson('GET', `/Environment/DirectoryContents?${new URLSearchParams({ Path: path, IncludeFiles: 'false' })}`)
  },

  async getActivityLog(limit = 100): Promise<{ Items: ActivityEntry[]; TotalRecordCount: number }> {
    return requestJson('GET', `/System/ActivityLog/Entries${queryString({ Limit: limit })}`)
  },

  getLocalizationOptions: noBody<LocalizationOption[]>('GET', '/Localization/Options'),

  getLocalizationCountries: noBody<LocalizationCountry[]>('GET', '/Localization/Countries'),

  // 服务器配置
  getServerConfiguration: noBody<ServerConfiguration>('GET', '/System/Configuration'),

  getMetadataProviderSettings: noBody<MetadataProviderSettings>('GET', '/Linlang/MetadataProviders'),

  getEnhancements: noBody<EnhancementsPayload>('GET', '/Linlang/Enhancements'),

  updateEnhancements: postBody<EnhancementsPatch, EnhancementsPayload>('/Linlang/Enhancements'),

  rebuildSearchIndex: noBody<BackgroundTriggerResponse>('POST', '/Linlang/Enhancements/RebuildSearchIndex'),

  triggerCatchUpRefresh: noBody<BackgroundTriggerResponse>('POST', '/Linlang/Enhancements/CatchUpRefresh'),

  updateServerConfiguration: (payload: Partial<ServerConfiguration> & UpdateMetadataProviderSettingsPayload) =>
    requestVoid('POST', '/System/Configuration', payload),

  restartServer: () => requestVoid('POST', '/System/Restart'),

  shutdownServer: () => requestVoid('POST', '/System/Shutdown'),

  getBackups: noBody<BackupListResponse>('GET', '/Linlang/Backups'),

  startBackup: noBody<BackupStatus>('POST', '/Linlang/Backups'),

  async uploadBackup(file: File): Promise<UploadedBackup> {
    const { res, generation } = await authenticatedFetch('/Linlang/Backups/Upload', {
      method: 'POST',
      headers: { 'Content-Type': 'application/gzip' },
      body: file,
    })
    return readBody(res.json(), generation) as Promise<UploadedBackup>
  },

  async restoreBackup(name: BackupFile['Name']): Promise<BackupStatus> {
    return requestJson('POST', `/Linlang/Backups/${encodePathSegment(name)}/Restore`)
  },

  async downloadBackup(name: BackupFile['Name']): Promise<void> {
    const path = `/Linlang/Backups/${encodePathSegment(name)}`
    const { res, generation } = await authenticatedFetch(path)
    const url = URL.createObjectURL(await readBody(res.blob(), generation))
    const link = document.createElement('a')
    link.href = url
    link.download = name
    document.body.appendChild(link)
    link.click()
    link.remove()
    window.setTimeout(() => URL.revokeObjectURL(url), 60_000)
  },
}
