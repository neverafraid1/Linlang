import type { ServerConfiguration } from '../../api'
import { validateNumericDraft } from '../../lib/numericInput.js'

export const numericSettings = {
  LogFileRetentionDays: { label: '日志保留天数', min: 1, max: 90, initial: 3 },
  ScanDeleteProtectMinItems: { label: '触发基线条目数', min: 0, max: 1_000_000, initial: 50 },
  ScanDeleteProtectMaxRatioPercent: { label: '单次最大删除比例 (%)', min: 0, max: 100, initial: 20 },
  MaxConcurrentTranscodes: { label: '最大并发转码数', min: 1, max: 256, initial: 5 },
  ImageRenderConcurrency: { label: '图片缩放渲染并发数', min: 1, max: 32, initial: 2 },
  ItemDtoConcurrency: { label: '大页条目组装并发数', min: 1, max: 64, initial: 4 },
  PasswordVerificationConcurrency: { label: '密码验证并发数', min: 1, max: 32, initial: 4 },
  ItemDetailCacheLimit: { label: '进程内详情缓存容量', min: 256, max: 65536, initial: 1024 },
  DatabaseMaxConnections: { label: 'PostgreSQL 最大连接池数', min: 2, max: 200, initial: 20 },
}

export type NumericSettingKey = keyof typeof numericSettings
export type NumericDraft = Partial<Record<NumericSettingKey, string>>

export function validateServerNumbers(cfg: ServerConfiguration, draft: NumericDraft) {
  const values = {} as Record<NumericSettingKey, string>
  const patch: Partial<Record<NumericSettingKey, number>> = {}
  const errors: string[] = []
  let ratioDisabled = false
  for (const key of Object.keys(numericSettings) as NumericSettingKey[]) {
    const { min, max, initial, label } = numericSettings[key]
    const baseline = cfg[key] ?? (key === 'DatabaseMaxConnections' ? cfg.ActiveDatabaseMaxConnections : undefined) ?? initial
    values[key] = draft[key] ?? String(baseline)
    const { value, error } = validateNumericDraft(values[key], min, max)
    if (value === null) {
      errors.push(`${label}：${error}`)
      continue
    }
    if (key === 'ScanDeleteProtectMaxRatioPercent') ratioDisabled = value === 100
    if (draft[key] !== undefined && value !== baseline) patch[key] = value
  }
  return { values, errors, ratioDisabled, patch: errors.length ? null : patch }
}
