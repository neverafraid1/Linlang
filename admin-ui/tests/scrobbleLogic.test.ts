import test from 'node:test'
import assert from 'node:assert/strict'
import type { ScrobbleStatus } from '../src/api.js'
import {
  optionsDirty, reconcileScrobbleOptions, recoveredAuthorization, remainingDeviceSeconds, scrobbleGuards,
} from '../src/pages/scrobbleLogic.js'

const status: ScrobbleStatus = {
  Provider: 'trakt', DisplayName: 'Trakt', Configured: true, Connected: true, Enabled: true,
  RemoteUsername: 'first', SupportsCollection: true, ScrobbleEnabled: true, SyncManualPlaystate: true,
  SyncFavorites: true, SyncCollection: false, ImportWatchedEnabled: true, ImportPlaybackProgress: false,
  SkipUnwatchedImport: true, ExcludedLibraryIds: ['1'], AvailableLibraries: [], LastSyncAt: null, LastError: null,
}
const clean = reconcileScrobbleOptions(null, status)
const dirty = { ...clean, form: { ...clean.form, ExcludedLibraryIds: ['1', '2'], SyncFavorites: false } }

test('unsaved sync flags and library exclusions independently block changing the account', () => {
  for (const form of [dirty.form, { ...clean.form, SyncFavorites: false }, { ...clean.form, ExcludedLibraryIds: ['2'] }]) {
    const guarded = scrobbleGuards({ ...clean, form }, false, false)
    assert.equal(guarded.isDirty, true)
    assert.equal(guarded.canDisconnect, false)
    assert.equal(guarded.canAuthorize, false)
    assert.equal(guarded.optionsBusy, false)
    assert.equal(guarded.syncDisabled, true)
  }
  for (const result of [status, { ...status, ...dirty.form }]) {
    const reset = reconcileScrobbleOptions(dirty, result, true)
    const guarded = scrobbleGuards(reset, false, false)
    assert.equal(guarded.isDirty, false)
    assert.equal(guarded.canDisconnect, true)
    assert.equal(guarded.canAuthorize, true)
    assert.deepEqual(reset.form.ExcludedLibraryIds, result.ExcludedLibraryIds)
  }
})

test('device authorization and disconnection lock both options and competing binding actions', () => {
  const changing = scrobbleGuards(clean, false, true)
  assert.equal(changing.optionsBusy, true)
  assert.equal(changing.canDisconnect, false)
  assert.equal(changing.canAuthorize, false)
  assert.equal(changing.syncDisabled, true)
  assert.equal(scrobbleGuards(clean, true, false).canAuthorize, false)
})

test('status refresh updates sync metadata without replacing the draft or its original baseline', () => {
  const latest = { ...status, LastSyncAt: '2026-01-02T00:00:00Z' }
  const refreshed = reconcileScrobbleOptions(dirty, latest)
  assert.equal(refreshed.form, dirty.form)
  assert.equal(refreshed.status, latest)
  assert.equal(refreshed.baseline, status)
  assert.equal(optionsDirty(refreshed), true)
  assert.equal(reconcileScrobbleOptions(clean, latest).form, clean.form)
  const changed = reconcileScrobbleOptions(dirty, { ...latest, RemoteUsername: 'second' })
  assert.equal(changed.form, dirty.form)
  assert.equal(scrobbleGuards(changed, false, false).conflict, true)
  assert.equal(scrobbleGuards(changed, false, false).optionsBusy, true)
  const next = reconcileScrobbleOptions(clean, { ...latest, RemoteUsername: 'second', ExcludedLibraryIds: [] })
  assert.deepEqual(next.form.ExcludedLibraryIds, [])
  assert.equal(optionsDirty(next), false)
  const provider = reconcileScrobbleOptions(dirty, { ...status, Provider: 'ducklog' })
  assert.deepEqual(provider.form.ExcludedLibraryIds, ['1'])
})

test('interrupted authorization requires evidence of a new binding on the same provider', () => {
  assert.equal(recoveredAuthorization(status, { ...status, LastSyncAt: 'now' }), false)
  assert.equal(recoveredAuthorization(status, { ...status, RemoteUsername: null }), false)
  assert.equal(recoveredAuthorization(status, { ...status, RemoteUsername: 'second' }), true)
  assert.equal(recoveredAuthorization({ ...status, Connected: false }, status), true)
  assert.equal(recoveredAuthorization(status, { ...status, Provider: 'ducklog', RemoteUsername: 'second' }), false)
  assert.equal(remainingDeviceSeconds(5001, 4000), 2)
  assert.equal(remainingDeviceSeconds(5001, 5001), 0)
  assert.equal(remainingDeviceSeconds(5001, 9999), 0)
})
