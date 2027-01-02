import type { Library, ParentalRatingOption, UserCopyOption, UserPolicy } from '../api'
import { validateNumericDraft } from '../lib/numericInput.js'

export const RESUME_REWIND_MIN_SECONDS = 0
export const RESUME_REWIND_MAX_SECONDS = 300

export function validateResumeRewindDraft(raw: string) {
  const result = validateNumericDraft(raw, RESUME_REWIND_MIN_SECONDS, RESUME_REWIND_MAX_SECONDS)
  return result.value === null
    ? { value: null, error: `恢复播放回退（秒）：${result.error}` }
    : { value: result.value, error: null }
}

const policyFields = {
  access: ['IsAdministrator', 'IsDisabled', 'IsHidden', 'EnableAllFolders', 'EnabledFolders'],
  playback: ['EnableContentDownloading', 'EnableVideoPlaybackTranscoding', 'SimultaneousStreamLimit', 'MaxParentalRating', 'EnableAllDevices', 'EnabledDevices'],
} satisfies Record<string, (keyof UserPolicy)[]>

export const maxStreamLimit = 2_147_483_647

export function validStreamLimit(value: number | undefined): boolean {
  return value !== undefined && Number.isInteger(value) && value >= 0 && value <= maxStreamLimit
}

export function enabledLibraryIds(ids: UserPolicy['EnabledFolders'] = []): Set<string> | null {
  if (!Array.isArray(ids) || ids.some(id => typeof id !== 'string' && !Number.isSafeInteger(id))) return null
  return new Set(ids.map(id => String(id).trim()))
}

export function userPermissionPreview(
  policy: UserPolicy,
  libraries: Pick<Library, 'Id' | 'Guid' | 'Name'>[],
  ratings: ParentalRatingOption[],
): Record<UserCopyOption, string> {
  const libraryNames = new Map(libraries.map(lib => [lib.Guid || lib.Id, lib.Name]))
  const enabled = enabledLibraryIds(policy.EnabledFolders)
  const folders = enabled
    ? [...enabled].map(id => libraryNames.get(id) ?? `ID ${id}`).join('、') || '未授权任何媒体库'
    : '媒体库列表无效'

  const max = policy.MaxParentalRating
  const rating = ratings.find(option => option.Value === max)
  const parental = [max == null ? '不限分级' : max === 0 ? '仅未分级' : `最高分级 ${rating?.Name ?? max}`]
  if (Array.isArray(policy.BlockedTags) && policy.BlockedTags.length) {
    parental.push(`${policy.IsTagBlockingModeInclusive ? '只允许标签' : '屏蔽标签'} ${policy.BlockedTags.join('、')}`)
  }
  const unrated = policy.BlockUnratedItems
  if (unrated === true) parental.push('屏蔽未分级内容')
  if (Array.isArray(unrated) && unrated.length) parental.push(`屏蔽未分级 ${unrated.join('、')}`)

  const limit = policy.SimultaneousStreamLimit
  const bitrate = policy.RemoteClientBitrateLimit
  return {
    Libraries: policy.EnableAllFolders ? '全部媒体库' : folders,
    ParentalControl: parental.join(' · '),
    Playback: [
      policy.EnableMediaPlayback ? '允许播放' : '禁止播放',
      `音频转码${policy.EnableAudioPlaybackTranscoding ? '开' : '关'}`,
      `视频转码${policy.EnableVideoPlaybackTranscoding ? '开' : '关'}`,
      `转封装${policy.EnablePlaybackRemuxing ? '开' : '关'}`,
      bitrate === 0 ? '远程码率不限' : `远程码率 ${bitrate} bps`,
      limit === 0 ? '并发不限' : `最多同时播放 ${limit} 路`,
    ].join(' · '),
  }
}

export function changedFields<T extends object>(
  baseline: T,
  draft: T,
  fields: (keyof T)[] = Object.keys(draft) as (keyof T)[],
): Partial<T> {
  const patch: Partial<T> = {}
  for (const field of fields) {
    if (JSON.stringify(baseline[field]) !== JSON.stringify(draft[field])) patch[field] = draft[field]
  }
  return patch
}

export function policyChanges(tab: keyof typeof policyFields, baseline: Partial<UserPolicy>, draft: Partial<UserPolicy>) {
  return changedFields(baseline, draft, policyFields[tab])
}
