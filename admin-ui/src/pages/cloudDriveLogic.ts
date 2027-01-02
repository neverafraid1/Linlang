import type { CloudDriveConfigView, UpdateCloudDriveConfigPayload } from '../api'
import { ApiError } from '../lib/httpError.js'
import { validateNumericDraft } from '../lib/numericInput.js'
import { parseOutboundOrigin } from '../lib/outbound.js'

export const CLOUD_DRIVE_PREFETCH_MIN_MB = 1
export const CLOUD_DRIVE_PREFETCH_MAX_MB = 256

export type CloudDriveDraft = Omit<UpdateCloudDriveConfigPayload, 'ExpectedOrigin' | 'PrefetchHeadMegabytes'> & {
  PrefetchHeadMegabytes?: string
}

export interface CloudDriveForm {
  saved: CloudDriveConfigView
  baseCloudDriveUrl: string
  draft: CloudDriveDraft
  credentialOrigin?: string
  conflict?: 'refresh' | 'sync'
}

export function createCloudDriveForm(saved: CloudDriveConfigView): CloudDriveForm {
  return { saved, baseCloudDriveUrl: saved.CloudDriveUrl, draft: {} }
}

export function validateCloudDrivePrefetch(raw: string) {
  return validateNumericDraft(raw, CLOUD_DRIVE_PREFETCH_MIN_MB, CLOUD_DRIVE_PREFETCH_MAX_MB, '起播预热大小（MB）')
}

export function withTokenDraft(current: CloudDriveDraft, token: string): CloudDriveDraft {
  const { ApiToken, ClearApiToken, ...rest } = current
  return token.trim() === '' ? rest : { ...rest, ApiToken: token }
}

function withoutCredentials({ ApiToken, Password, ClearApiToken, ClearPassword, ...rest }: CloudDriveDraft): CloudDriveDraft {
  return rest
}

export function cloudDriveNeedsSync(form: CloudDriveForm) {
  return !!form.conflict || parseOutboundOrigin(form.baseCloudDriveUrl) !== parseOutboundOrigin(form.saved.CloudDriveUrl)
}

export function editCloudDriveForm(
  form: CloudDriveForm,
  update: (draft: CloudDriveDraft) => CloudDriveDraft,
): CloudDriveForm {
  if (cloudDriveNeedsSync(form)) return form
  const draft = update(form.draft)
  const origin = parseOutboundOrigin(draft.CloudDriveUrl ?? form.saved.CloudDriveUrl)
  const previous = parseOutboundOrigin(form.draft.CloudDriveUrl ?? form.saved.CloudDriveUrl)
  if (origin !== previous || !origin) {
    return { ...form, draft: withoutCredentials(draft), credentialOrigin: undefined }
  }
  return { ...form, draft, credentialOrigin: draft.ApiToken || draft.Password ? origin : undefined }
}

export function cloudDriveConflict(form: CloudDriveForm, error: unknown): CloudDriveForm | null {
  if (!(error instanceof ApiError) || error.status !== 409) return null
  return { ...form, draft: withoutCredentials(form.draft), credentialOrigin: undefined, conflict: 'refresh' }
}

export function refreshCloudDriveForm(form: CloudDriveForm | null, saved: CloudDriveConfigView): CloudDriveForm {
  if (!form || (!form.conflict && !Object.keys(form.draft).length)) return createCloudDriveForm(saved)
  const next = { ...form, saved }
  if (!cloudDriveNeedsSync(next)) return next
  return { ...next, draft: withoutCredentials(form.draft), credentialOrigin: undefined, conflict: 'sync' }
}

export function syncCloudDriveForm(form: CloudDriveForm): CloudDriveForm {
  if (form.conflict === 'refresh') return form
  const { CloudDriveUrl, ...draft } = withoutCredentials(form.draft)
  return { ...createCloudDriveForm(form.saved), draft }
}

export function buildCloudDriveUpdate(form: CloudDriveForm): UpdateCloudDriveConfigPayload {
  if (cloudDriveNeedsSync(form)) throw new Error('服务器的 CloudDrive2 地址已变更，请先同步最新地址')
  const expected = parseOutboundOrigin(form.saved.CloudDriveUrl)
  const target = parseOutboundOrigin(form.draft.CloudDriveUrl ?? form.saved.CloudDriveUrl)
  if (expected === null || target === null) throw new Error('请输入有效的 CloudDrive2 HTTP 或 HTTPS 服务地址')
  if ((form.draft.ApiToken || form.draft.Password) && (!target || target !== form.credentialOrigin)) {
    throw new Error('服务地址已变更，请重新填写凭据')
  }
  const { PrefetchHeadMegabytes, ...rest } = form.draft
  const payload: UpdateCloudDriveConfigPayload = { ...rest, ExpectedOrigin: expected }
  if (PrefetchHeadMegabytes !== undefined) {
    const parsed = validateCloudDrivePrefetch(PrefetchHeadMegabytes)
    if (parsed.value === null) throw new Error(parsed.error)
    payload.PrefetchHeadMegabytes = parsed.value
  }
  return payload
}
