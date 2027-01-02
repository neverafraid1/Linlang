import type { EnhancementGlobalConfig } from '../api'
import { validateNumericFields } from '../lib/numericInput.js'

export const enhancementNumericFields = {
  MediaInfoConcurrency: { label: '媒体探测并发数', min: 1, max: 16, initial: 1 },
  MetadataScrapeConcurrency: { label: '元数据刮削并发数', min: 1, max: 16, initial: 1 },
  MarkerDetectionConcurrency: { label: '片头 / 缩略图并发数', min: 1, max: 4, initial: 1 },
  RemoteStrmProbeIntervalMs: { label: '远程 STRM 探测间隔（毫秒）', min: 0, max: 60000, initial: 0 },
  EpisodeCatchUpLookbackDays: { label: '回溯天数', min: 1, max: 90, initial: 14 },
} as const

export type EnhancementNumericKey = keyof typeof enhancementNumericFields
export type EnhancementNumericDraft = Partial<Record<EnhancementNumericKey, string>>

export function validateEnhancementNumbers(
  baseline: EnhancementGlobalConfig,
  draft: EnhancementNumericDraft,
) {
  return validateNumericFields(enhancementNumericFields, baseline, draft)
}
