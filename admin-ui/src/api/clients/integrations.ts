import type {
  CloudDriveConfigView,
  CloudDriveTestResult,
  DirectLinkCacheClearResult,
  DirectLinkConfigView,
  DirectLinkLogEntry,
  DirectLinkTestRequest,
  DirectLinkTestResult,
  PosterizarrConfigView,
  UpdatePosterizarrConfigPayload,
  PosterizarrTestRequest,
  PosterizarrTestResult,
  PosterizarrLogEntry,
  ScrobbleDeviceCodeStart,
  ScrobbleDevicePollResult,
  ScrobbleExportReport,
  ScrobbleImportQuery,
  ScrobbleImportReport,
  ScrobbleLogEntry,
  ScrobbleOptionsPayload,
  ScrobbleProviderId,
  ScrobbleStatus,
  UpdateCloudDriveConfigPayload,
  UpdateDirectLinkConfigPayload,
  UserNotificationInfo,
  WebhookDeliveryRecord,
  WebhookTestResult,
  CloudDrivePathMappings,
  NotificationCategoryInfo,
  NotificationSampleInfo,
  CloudDriveInfo,
  CloudDriveMonitorStatus,
  CloudDrivePrefetchStatus,
} from '../models/index.js'
import { requestJson, requestVoid, noBody, postBody, queryString } from '../transport.js'
import { encodePathSegment } from '../../lib/urls.js'

export const integrationsClient = {
  getCloudDriveConfig: noBody<CloudDriveConfigView>('GET', '/Linlang/CloudDrive/Config'),

  updateCloudDriveConfig: postBody<UpdateCloudDriveConfigPayload, CloudDriveConfigView>('/Linlang/CloudDrive/Config'),

  async testCloudDriveConnection(payload?: UpdateCloudDriveConfigPayload): Promise<CloudDriveTestResult> {
    return requestJson('POST', '/Linlang/CloudDrive/Test', payload || {})
  },

  getCloudDriveInfo: noBody<CloudDriveInfo>('GET', '/CloudDrive/Info'),

  getCloudDrivePathMappings: noBody<CloudDrivePathMappings>('GET', '/CloudDrive/PathMappings'),

  getCloudDriveStatus: noBody<CloudDriveMonitorStatus>('GET', '/CloudDrive/Status'),

  getCloudDrivePrefetchStatus: noBody<CloudDrivePrefetchStatus>('GET', '/CloudDrive/PrefetchStatus'),

  posterizarr: {
    getConfig: noBody<PosterizarrConfigView>('GET', '/Linlang/Posterizarr/Config'),
    updateConfig: postBody<UpdatePosterizarrConfigPayload, PosterizarrConfigView>('/Linlang/Posterizarr/Config'),
    testConnection: postBody<PosterizarrTestRequest, PosterizarrTestResult>('/Linlang/Posterizarr/Test'),
    getLogs: noBody<PosterizarrLogEntry[]>('GET', '/Linlang/Posterizarr/Logs'),
  },

  getDirectLinkConfig: noBody<DirectLinkConfigView>('GET', '/Linlang/DirectLink/Config'),

  updateDirectLinkConfig: postBody<UpdateDirectLinkConfigPayload, DirectLinkConfigView>('/Linlang/DirectLink/Config'),

  testDirectLink: postBody<DirectLinkTestRequest, DirectLinkTestResult>('/Linlang/DirectLink/Test'),

  getDirectLinkLogs: noBody<DirectLinkLogEntry[]>('GET', '/Linlang/DirectLink/Logs'),

  clearDirectLinkCache: noBody<DirectLinkCacheClearResult>('POST', '/Linlang/DirectLink/Cache/Clear'),

  getNotificationTypes: noBody<NotificationCategoryInfo[]>('GET', '/Notifications/Types'),

  getConfiguredNotifications: noBody<UserNotificationInfo[]>('GET', '/Notifications/Services/Configured'),

  saveConfiguredNotification: postBody<UserNotificationInfo, UserNotificationInfo>('/Notifications/Services/Configured'),

  async deleteConfiguredNotification(id: string): Promise<void> {
    return requestVoid('DELETE', `/Notifications/Services/Configured${queryString({ Id: id })}`)
  },

  testWebhook: postBody<UserNotificationInfo, WebhookTestResult>('/Linlang/Webhooks/Test'),

  async getWebhookSample(enableMultipart: boolean, signal?: AbortSignal): Promise<NotificationSampleInfo> {
    return requestJson('GET', `/Webhooks/Sample${queryString({ EnableMultipartFormData: enableMultipart })}`, undefined, signal)
  },

  getWebhookDeliveries: noBody<WebhookDeliveryRecord[]>('GET', '/Linlang/Webhooks/Deliveries'),

  clearWebhookDeliveries: () => requestVoid('DELETE', '/Linlang/Webhooks/Deliveries'),

  async getScrobbleStatus(provider: ScrobbleProviderId): Promise<ScrobbleStatus> {
    return requestJson('GET', `/Linlang/Scrobble/${encodePathSegment(provider)}/Status`)
  },

  async startScrobbleDeviceCode(provider: ScrobbleProviderId): Promise<ScrobbleDeviceCodeStart> {
    return requestJson('POST', `/Linlang/Scrobble/${encodePathSegment(provider)}/DeviceCode`, {})
  },

  async pollScrobbleDeviceCode(provider: ScrobbleProviderId): Promise<ScrobbleDevicePollResult> {
    return requestJson('POST', `/Linlang/Scrobble/${encodePathSegment(provider)}/DevicePoll`, {})
  },

  async disconnectScrobble(provider: ScrobbleProviderId): Promise<void> {
    return requestVoid('POST', `/Linlang/Scrobble/${encodePathSegment(provider)}/Disconnect`, {})
  },

  async updateScrobbleOptions(
    provider: ScrobbleProviderId,
    payload: ScrobbleOptionsPayload,
  ): Promise<void> {
    return requestVoid('POST', `/Linlang/Scrobble/${encodePathSegment(provider)}/Options`, payload)
  },

  async importScrobble(
    provider: ScrobbleProviderId,
    forceFull: ScrobbleImportQuery['ForceFull'] = false,
  ): Promise<ScrobbleImportReport> {
    return requestJson(
      'POST',
      `/Linlang/Scrobble/${encodePathSegment(provider)}/Sync/Import${queryString({
        ForceFull: forceFull || undefined,
      } satisfies ScrobbleImportQuery)}`,
      {},
    )
  },

  async exportScrobble(provider: ScrobbleProviderId): Promise<ScrobbleExportReport> {
    return requestJson('POST', `/Linlang/Scrobble/${encodePathSegment(provider)}/Sync/Export`, {})
  },

  async getScrobbleLogs(provider: ScrobbleProviderId): Promise<ScrobbleLogEntry[]> {
    return requestJson('GET', `/Linlang/Scrobble/${encodePathSegment(provider)}/Logs`)
  },

  async clearScrobbleLogs(provider: ScrobbleProviderId): Promise<void> {
    return requestVoid('DELETE', `/Linlang/Scrobble/${encodePathSegment(provider)}/Logs`)
  },
}
