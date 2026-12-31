import type {
  PlaybackHistoryEntry,
  PlaybackHistoryPage,
  PlaybackHistoryQuery,
  PlaybackStatsCleanupRequest,
  PlaybackStatsCleanupResult,
  PlaybackStatsSettings,
  PlaybackStatsSummary,
  PlaybackStatsSummaryQuery,
  UpdatePlaybackStatsSettingsPayload,
} from '../models/index.js'
import { requestJson, requestVoid, noBody, postBody, queryString } from '../transport.js'
import { encodePathSegment } from '../../lib/urls.js'

export const playbackClient = {
  // 播放统计
  async getPlaybackStatsSummary(params: PlaybackStatsSummaryQuery = {}): Promise<PlaybackStatsSummary> {
    return requestJson('GET', `/Linlang/PlaybackStats/Summary${queryString(params)}`)
  },

  async getPlaybackStatsHistory(params: PlaybackHistoryQuery = {}): Promise<PlaybackHistoryPage> {
    return requestJson('GET', `/Linlang/PlaybackStats/History${queryString(params)}`)
  },

  async deletePlaybackStatsHistoryItem(id: PlaybackHistoryEntry['Id']): Promise<void> {
    return requestVoid('DELETE', `/Linlang/PlaybackStats/History/${encodePathSegment(id)}`)
  },

  getPlaybackStatsSettings: noBody<PlaybackStatsSettings>('GET', '/Linlang/PlaybackStats/Settings'),

  updatePlaybackStatsSettings: postBody<UpdatePlaybackStatsSettingsPayload, PlaybackStatsSettings>('/Linlang/PlaybackStats/Settings'),

  async cleanupPlaybackStats(mode: PlaybackStatsCleanupRequest['Mode']): Promise<PlaybackStatsCleanupResult> {
    return requestJson('POST', '/Linlang/PlaybackStats/Cleanup', { Mode: mode } satisfies PlaybackStatsCleanupRequest)
  },
}
