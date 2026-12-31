import type { ApiKey, Device, QueryResult, Session } from '../models/index.js'
import { requestJson, requestOptionalJson, requestVoid, noBody, queryString } from '../transport.js'
import { encodePathSegment } from '../../lib/urls.js'

export const sessionsClient = {
  // 会话
  getSessions: noBody<Session[]>('GET', '/Sessions'),

  async sendSessionCommand(id: string, name: string, commandArguments: Record<string, unknown> = {}) {
    return requestVoid('POST', `/Sessions/${encodePathSegment(id)}/Command`, { Name: name, Arguments: commandArguments })
  },

  async sendSessionPlayState(id: string, command: 'Pause' | 'Unpause' | 'Stop' | 'Seek', body: Record<string, unknown> = {}) {
    return requestVoid('POST', `/Sessions/${encodePathSegment(id)}/Playing/${encodePathSegment(command)}`, body)
  },

  async sendSessionMessage(id: string, header: string, text: string, timeoutMs = 5000) {
    return requestVoid('POST', `/Sessions/${encodePathSegment(id)}/Message${queryString({
      Header: header,
      Text: text,
      TimeoutMs: timeoutMs,
    })}`)
  },

  // API Keys
  async getApiKeys(startIndex: number, limit: number): Promise<QueryResult<ApiKey>> {
    return requestJson('GET', `/Auth/Keys${queryString({ StartIndex: startIndex, Limit: limit })}`)
  },

  async createApiKey(appName: string): Promise<void> {
    return requestVoid('POST', `/Auth/Keys${queryString({ app: appName })}`)
  },

  async deleteApiKey(key: string) {
    return requestVoid('DELETE', `/Auth/Keys/${encodePathSegment(key)}`)
  },

  // 设备
  async getDevices(params: { startIndex?: number; limit?: number; sortOrder?: string } = {}): Promise<QueryResult<Device>> {
    return requestJson('GET', `/Devices${queryString({
      StartIndex: params.startIndex,
      Limit: params.limit,
      SortOrder: params.sortOrder,
    })}`)
  },

  async deleteDevice(id: string) {
    return requestVoid('DELETE', `/Devices${queryString({ Id: id })}`)
  },

  async getDeviceOptions(id: string): Promise<{ CustomName?: string }> {
    return requestJson('GET', `/Devices/Options${queryString({ Id: id })}`)
  },

  async updateDeviceOptions(id: string, options: { CustomName?: string }) {
    return requestVoid('POST', `/Devices/Options${queryString({ Id: id })}`, options)
  },

  async getDeviceInfo(id: string): Promise<Device | null> {
    return requestOptionalJson('GET', `/Devices/Info${queryString({ Id: id })}`)
  },
}
