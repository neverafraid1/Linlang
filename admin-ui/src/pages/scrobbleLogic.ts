import type { ScrobbleOptionsPayload, ScrobbleStatus } from '../api'

export function optionsFromStatus(status: ScrobbleStatus): ScrobbleOptionsPayload {
  return {
    Enabled: status.Enabled,
    ScrobbleEnabled: status.ScrobbleEnabled,
    SyncManualPlaystate: status.SyncManualPlaystate,
    SyncFavorites: status.SyncFavorites,
    SyncCollection: status.SupportsCollection ? status.SyncCollection : false,
    ImportWatchedEnabled: status.ImportWatchedEnabled,
    ImportPlaybackProgress: status.ImportPlaybackProgress,
    SkipUnwatchedImport: status.SkipUnwatchedImport,
    ExcludedLibraryIds: [...status.ExcludedLibraryIds],
  }
}

export interface ScrobbleEditor {
  status: ScrobbleStatus
  baseline: ScrobbleStatus
  form: ScrobbleOptionsPayload
}

function sameBinding(a: ScrobbleStatus, b: ScrobbleStatus) {
  return a.Provider === b.Provider && a.Connected === b.Connected && a.RemoteUsername === b.RemoteUsername
}

// Ordinary sync updates LastSyncAt too. It cannot prove that a device code was consumed.
export function recoveredAuthorization(before: ScrobbleStatus, latest: ScrobbleStatus) {
  return before.Provider === latest.Provider && latest.Connected && (
    !before.Connected || (!!before.RemoteUsername && !!latest.RemoteUsername && before.RemoteUsername !== latest.RemoteUsername)
  )
}

export function optionsDirty(editor: ScrobbleEditor | null) {
  return !!editor && JSON.stringify(optionsFromStatus(editor.baseline)) !== JSON.stringify(editor.form)
}

export function reconcileScrobbleOptions(
  editor: ScrobbleEditor | null, status: ScrobbleStatus, reset = false,
): ScrobbleEditor {
  if (!editor || reset || editor.status.Provider !== status.Provider ||
      (!sameBinding(editor.baseline, status) && !optionsDirty(editor))) {
    return { status, baseline: status, form: optionsFromStatus(status) }
  }
  return { ...editor, status }
}

export function scrobbleGuards(editor: ScrobbleEditor | null, busy: boolean, bindingBusy: boolean) {
  const isDirty = optionsDirty(editor)
  const bindingChanged = !!editor && !sameBinding(editor.baseline, editor.status)
  const optionsChanged = !!editor &&
    JSON.stringify(optionsFromStatus(editor.status)) !== JSON.stringify(optionsFromStatus(editor.baseline))
  const conflict = bindingChanged || optionsChanged
  const optionsBusy = busy || bindingBusy || conflict
  const bindingDisabled = optionsBusy || isDirty
  return {
    isDirty, optionsBusy, conflict,
    canAuthorize: !bindingDisabled && !!editor?.status.Configured,
    canDisconnect: !bindingDisabled && !!editor?.status.Connected,
    syncDisabled: bindingDisabled || !editor?.status.Configured || !editor.status.Connected,
  }
}

export function remainingDeviceSeconds(expiresAt: number, now: number) {
  return Math.max(0, Math.ceil((expiresAt - now) / 1000))
}
