import { useEffect, useRef, useState, type FormEvent } from 'react'
import {
  api, type LocalizationCountry, type LocalizationOption, type PlaybackTrackPreferences,
  type ServerConfiguration, type SystemInfo,
} from '../../api'
import { useFeedback } from '../../components/Feedback'
import { normalizePlaybackTrackPreferences, playbackTrackPreferencesEqual } from '../../components/TrackPreferenceEditor'
import {
  clearViewCache, deleteCachedView, getCachedView, invalidateDashboardCache, setCachedView,
} from '../../lib/viewCache'
import { useBackupMonitor } from '../useBackupMonitor'
import { validateServerNumbers, type NumericDraft, type NumericSettingKey } from './serverSettingsLogic'

const SETTINGS_CACHE_KEY = 'page:settings'

interface SettingsSnapshot {
  sysInfo: SystemInfo
  cfg: ServerConfiguration
  metadataLanguages: LocalizationOption[]
  metadataCountries: LocalizationCountry[]
}

type SettingsDraft = Partial<Pick<ServerConfiguration,
  | 'ServerName' | 'LogLevel' | 'PreferredMetadataLanguage' | 'MetadataCountryCode'
  | 'HardwareAcceleration' | 'AllowHwTranscodeSoftwareFallback' | 'EnableSubtitleExtraction' | 'EnableOnTheFlyAttachmentExtraction'
  | 'PlaybackTrackPreferences'
  | 'EnableLanDiscovery' | 'LanDiscoveryAdvertiseUrl'
  | 'OpenSubtitlesUsername' | 'HttpProxy'
>>

export type CredentialKey =
  | 'TmdbApiKey'
  | 'TvdbApiKey'
  | 'FanartApiKey'
  | 'BangumiAccessToken'
  | 'OpenSubtitlesApiKey'
  | 'OpenSubtitlesPassword'
type CredentialDraft = Partial<Record<CredentialKey, string>>

function removeSavedFields<T extends object>(current: T, submitted: T): T {
  const next = { ...current }
  for (const key of Object.keys(submitted) as (keyof T)[]) {
    if (current[key] === submitted[key]) delete next[key]
  }
  return next
}

export function useServerSettingsDraft(backupVisible: boolean) {
  const { toast, confirm } = useFeedback()
  const [snapshot, setSnapshot] = useState(() => getCachedView<SettingsSnapshot>(SETTINGS_CACHE_KEY))
  const serverCfg = snapshot?.cfg
  const [draft, setDraft] = useState<SettingsDraft>({})
  const [credentials, setCredentials] = useState<CredentialDraft>({})
  const [rawNumbers, setRawNumbers] = useState<NumericDraft>({})
  const [loading, setLoading] = useState(!snapshot)
  const [error, setError] = useState('')
  const [saving, setSaving] = useState(false)
  const pendingLoad = useRef<Promise<SettingsSnapshot> | null>(null)

  async function readSnapshot(): Promise<SettingsSnapshot> {
    const [sysInfo, configuration, providers, metadataLanguages, metadataCountries] = await Promise.all([
      api.getSystemInfo(),
      api.getServerConfiguration(),
      api.getMetadataProviderSettings(),
      api.getLocalizationOptions().catch(() => []),
      api.getLocalizationCountries().catch(() => []),
    ])
    return { sysInfo, cfg: { ...configuration, ...providers }, metadataLanguages, metadataCountries }
  }

  async function load() {
    const request = readSnapshot()
    pendingLoad.current = request
    setLoading(true)
    setError('')
    try {
      const result = await request
      if (pendingLoad.current !== request) return false
      setSnapshot(result)
      setCachedView(SETTINGS_CACHE_KEY, result)
      return true
    } catch (reason) {
      if (pendingLoad.current === request) setError(reason instanceof Error ? reason.message : '加载失败')
      return false
    } finally {
      if (pendingLoad.current === request) setLoading(false)
    }
  }

  useEffect(() => {
    void load()
    return () => { pendingLoad.current = null }
  }, [])

  const monitor = useBackupMonitor(backupVisible, async discardDrafts => {
    clearViewCache()
    if (!await load()) return false
    if (discardDrafts) {
      setDraft({})
      setCredentials({})
      setRawNumbers({})
    }
    return true
  })
  const restoring = useRef(monitor.restoring)
  restoring.current = monitor.restoring

  function updateNumber(key: NumericSettingKey, raw: string) {
    setRawNumbers(current => ({ ...current, [key]: raw }))
  }

  function update<K extends keyof SettingsDraft>(key: K, value: SettingsDraft[K]) {
    setDraft(current => {
      const next = { ...current, [key]: value }
      // While a save is in flight the previous server value can itself be a new edit.
      if (!saving && value === serverCfg?.[key]) delete next[key]
      return next
    })
  }

  function updateTrackPreferences(
    updater: (current: PlaybackTrackPreferences) => PlaybackTrackPreferences,
  ) {
    setDraft(current => {
      const base = normalizePlaybackTrackPreferences(serverCfg?.PlaybackTrackPreferences)
      const currentPrefs = current.PlaybackTrackPreferences
        ? normalizePlaybackTrackPreferences(current.PlaybackTrackPreferences)
        : base
      const nextPrefs = updater(currentPrefs)
      const next: SettingsDraft = { ...current, PlaybackTrackPreferences: nextPrefs }
      if (!saving && playbackTrackPreferencesEqual(nextPrefs, base)) {
        delete next.PlaybackTrackPreferences
      }
      return next
    })
  }

  function updateCredential(key: CredentialKey, value: string) {
    setCredentials(current => {
      const next = { ...current }
      if (value) next[key] = value
      else delete next[key]
      return next
    })
  }

  const numbers = serverCfg && validateServerNumbers(serverCfg, rawNumbers)
  const invalidCredentials = Object.values(credentials).some(value => !value.trim() || value === '********')
  const validationErrors = [...(numbers?.errors ?? [])]
  if (invalidCredentials) validationErrors.push('请填写有效凭据，留空可保留原值')
  const hasChanges = [draft, credentials, numbers?.patch ?? {}].some(fields => Object.keys(fields).length > 0)
  const canSave = hasChanges && !saving && !monitor.restoring && !validationErrors.length

  async function handleSave(event: FormEvent) {
    event.preventDefault()
    if (!serverCfg || !numbers?.patch || !canSave) return
    const submitted = { ...draft, ...numbers.patch }
    pendingLoad.current = null
    setLoading(false)
    setSaving(true)
    setError('')
    try {
      await api.updateServerConfiguration({ ...submitted, ...credentials })
      deleteCachedView(SETTINGS_CACHE_KEY)
      if ('ServerName' in submitted) invalidateDashboardCache()
      setSnapshot(current => current && { ...current, cfg: { ...current.cfg, ...submitted } })
      setDraft(current => removeSavedFields(current, draft))
      setCredentials(current => removeSavedFields(current, credentials))
      setRawNumbers(current => removeSavedFields(current, rawNumbers))
      toast.success('设置已保存')
      await load()
    } catch (reason) {
      toast.exception(reason, '保存失败')
    } finally {
      setSaving(false)
    }
  }

  async function clearProviderKey(provider: CredentialKey, label: string) {
    const ok = await confirm({
      title: `清除 ${label} 凭据`,
      confirmLabel: '清除',
      danger: true,
    })
    if (!ok || restoring.current) return
    const submitted = { [provider]: credentials[provider] }
    pendingLoad.current = null
    setLoading(false)
    setSaving(true)
    try {
      await api.updateServerConfiguration({ [provider]: '' })
      deleteCachedView(SETTINGS_CACHE_KEY)
      setCredentials(current => removeSavedFields(current, submitted))
      toast.success('已清除凭据')
      await load()
    } catch (reason) {
      toast.exception(reason, '操作失败')
    } finally {
      setSaving(false)
    }
  }

  const editor = snapshot && numbers && {
    ...snapshot, merged: { ...snapshot.cfg, ...draft, ...numbers.patch },
    numbers, saving, credentials, update, updateNumber, updateTrackPreferences, updateCredential, clearProviderKey,
  }
  return { editor, monitor, loading, error, load, saving, canSave, validationErrors, handleSave }
}

export type SettingsEditor = NonNullable<ReturnType<typeof useServerSettingsDraft>['editor']>
