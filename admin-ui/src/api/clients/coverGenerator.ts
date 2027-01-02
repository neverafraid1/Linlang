import type {
  CoverBatchGenerateRequest,
  CoverBatchGenerateResponse,
  CoverFontInfoDto,
  CoverFontUploadResponse,
  CoverGenerateRequest,
  CoverGenerateResponse,
  CoverGeneratorConfigResponse,
  CoverPreviewRequest,
  UpdateCoverGeneratorConfigRequest,
} from '../models/index.js'
import { authenticatedFetch, readBody, requestJson, requestVoid, postBody } from '../transport.js'
import { encodePathSegment } from '../../lib/urls.js'

export const coverGeneratorClient = {
  // 媒体库与合集封面生成器
  coverGenerator: {
    async getConfig(signal?: AbortSignal): Promise<CoverGeneratorConfigResponse> {
      return requestJson<CoverGeneratorConfigResponse>('GET', '/Linlang/CoverGenerator/Config', undefined, signal)
    },

    saveConfig: postBody<UpdateCoverGeneratorConfigRequest, CoverGeneratorConfigResponse>('/Linlang/CoverGenerator/Config'),

    async previewCover(payload: CoverPreviewRequest, signal?: AbortSignal): Promise<Blob> {
      const { res, generation } = await authenticatedFetch('/Linlang/CoverGenerator/Preview', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(payload),
        signal,
      })
      return readBody(res.blob(), generation)
    },

    generateCover: postBody<CoverGenerateRequest, CoverGenerateResponse>('/Linlang/CoverGenerator/Generate'),

    generateBatch: postBody<CoverBatchGenerateRequest, CoverBatchGenerateResponse>('/Linlang/CoverGenerator/GenerateBatch'),

    async uploadFont(file: File): Promise<CoverFontInfoDto> {
      const form = new FormData()
      form.append('file', file, file.name)
      const { res, generation } = await authenticatedFetch('/Linlang/CoverGenerator/Fonts', {
        method: 'POST',
        body: form,
      })
      const data = (await readBody(res.json(), generation)) as CoverFontUploadResponse
      return data.Font
    },

    async deleteFont(fontId: string): Promise<void> {
      await requestVoid('DELETE', `/Linlang/CoverGenerator/Fonts/${encodePathSegment(fontId)}`)
    },
  },
}
