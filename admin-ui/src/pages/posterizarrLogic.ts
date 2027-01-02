import type { PosterizarrConfigView, PosterizarrTestRequest, UpdatePosterizarrConfigPayload } from '../api/generated'
import { validateNumericDraft } from '../lib/numericInput.js'
import { parseOutboundOrigin } from '../lib/outbound.js'

export const POSTERIZARR_TIMEOUT_MIN_MS = 1000
export const POSTERIZARR_TIMEOUT_MAX_MS = 30000

export function originOf(raw: string) {
  return parseOutboundOrigin(raw)
}

export function validatePosterizarrTimeout(raw: string) {
  const result = validateNumericDraft(raw, POSTERIZARR_TIMEOUT_MIN_MS, POSTERIZARR_TIMEOUT_MAX_MS)
  return result.value === null
    ? { value: null, error: `超时（毫秒）：${result.error}` }
    : { value: result.value, error: null }
}

export function draftOf(config: PosterizarrConfigView) {
  const { Enabled, ServerUrl, TimeoutMs, AutoDispatch, DispatchEpisodes, EnableWsSync } = config
  return {
    Enabled,
    ServerUrl,
    TimeoutMs: String(TimeoutMs),
    AutoDispatch,
    DispatchEpisodes,
    EnableWsSync,
    ApiKey: '',
    ClearApiKey: false,
  }
}

export type Draft = ReturnType<typeof draftOf>

export function editDraft(form: Draft, patch: Partial<Draft>): Draft {
  const next = { ...form, ...patch }
  if (next.ClearApiKey || originOf(form.ServerUrl) !== originOf(next.ServerUrl)) next.ApiKey = ''
  return next
}

export function testPayload(base: PosterizarrConfigView, draft: Draft): PosterizarrTestRequest {
  const timeout = validatePosterizarrTimeout(draft.TimeoutMs)
  if (timeout.value === null) throw new Error(timeout.error)
  const ServerUrl = draft.ServerUrl.trim()
  const ApiKey = draft.ClearApiKey ? undefined : draft.ApiKey.trim() || undefined
  const ClearApiKey = draft.ClearApiKey || (!ApiKey && originOf(ServerUrl) !== originOf(base.ServerUrl))
  return { ServerUrl, TimeoutMs: timeout.value, ApiKey, ClearApiKey }
}

export function updatePayload(base: PosterizarrConfigView, draft: Draft): UpdatePosterizarrConfigPayload {
  const { Enabled, AutoDispatch, DispatchEpisodes, EnableWsSync } = draft
  return {
    ...testPayload(base, draft), Enabled, AutoDispatch, DispatchEpisodes, EnableWsSync,
    ExpectedServerOrigin: originOf(base.ServerUrl) ?? '',
  }
}

export function isConfigStale(base: PosterizarrConfigView, live: PosterizarrConfigView): boolean {
  return (
    base.Enabled !== live.Enabled ||
    base.ServerUrl.trim() !== live.ServerUrl.trim() ||
    originOf(base.ServerUrl) !== originOf(live.ServerUrl) ||
    base.HasApiKey !== live.HasApiKey ||
    base.TimeoutMs !== live.TimeoutMs ||
    base.AutoDispatch !== live.AutoDispatch ||
    base.DispatchEpisodes !== live.DispatchEpisodes ||
    base.EnableWsSync !== live.EnableWsSync
  )
}
