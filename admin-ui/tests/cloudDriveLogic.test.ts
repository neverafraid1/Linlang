import test from 'node:test'
import assert from 'node:assert/strict'
import {
  buildCloudDriveUpdate, CLOUD_DRIVE_PREFETCH_MAX_MB, CLOUD_DRIVE_PREFETCH_MIN_MB, cloudDriveConflict,
  cloudDriveNeedsSync, createCloudDriveForm, editCloudDriveForm, refreshCloudDriveForm, syncCloudDriveForm,
  validateCloudDrivePrefetch,
} from '../src/pages/cloudDriveLogic.js'
import { api, ApiError } from '../src/api.js'

const saved = {
  CloudDriveUrl: 'https://NAS:443/api', HasApiToken: true, HasPassword: true, Username: 'alice',
  EnableLibraryRefresh: false, EnablePlaybackPrefetch: true, PrefetchHeadMegabytes: 32, PathPrefixOverrides: '',
}
const credentials = { ApiToken: 'local', Password: 'secret' }
const form = editCloudDriveForm(createCloudDriveForm(saved), () => ({ ...credentials, Username: 'bob' }))

test('CloudDrive save and test bind secrets to the edited origin and compare the saved origin', () => {
  assert.deepEqual(buildCloudDriveUpdate(form), { ...credentials, Username: 'bob', ExpectedOrigin: 'https://nas' })
  const same = editCloudDriveForm(form, draft => ({ ...draft, CloudDriveUrl: 'https://nas/other' }))
  assert.equal(buildCloudDriveUpdate(same).Password, 'secret')
  for (const url of ['http://nas', 'https://nas:8443', 'https://other', '', 'bad']) {
    const changed = editCloudDriveForm(same, draft => ({ ...draft, CloudDriveUrl: url }))
    assert.deepEqual(changed.draft, { CloudDriveUrl: url, Username: 'bob' })
    assert.equal(changed.credentialOrigin, undefined)
  }
  const target = editCloudDriveForm(form, draft => ({ ...draft, CloudDriveUrl: 'https://other' }))
  const retyped = editCloudDriveForm(target, draft => ({ ...draft, Password: 'new' }))
  assert.deepEqual(buildCloudDriveUpdate(retyped), {
    Username: 'bob', CloudDriveUrl: 'https://other', Password: 'new', ExpectedOrigin: 'https://nas',
  })
  assert.throws(() => buildCloudDriveUpdate({ ...target, draft: { ...target.draft, ...credentials } }), /重新填写/)
  const first = createCloudDriveForm({ ...saved, CloudDriveUrl: '' })
  assert.equal(buildCloudDriveUpdate(first).ExpectedOrigin, '')
  assert.throws(() => buildCloudDriveUpdate({ ...form, draft: { CloudDriveUrl: 'ftp://nas' } }), /有效/)
})

test('CloudDrive refresh detects remote drift and forces a clean explicit sync', () => {
  const changed = refreshCloudDriveForm(form, { ...saved, CloudDriveUrl: 'https://other' })
  assert.ok(cloudDriveNeedsSync(changed))
  assert.deepEqual(changed.draft, { Username: 'bob' })
  assert.throws(() => buildCloudDriveUpdate(changed), /同步/)
  assert.equal(editCloudDriveForm(changed, () => credentials), changed)
  assert.deepEqual(buildCloudDriveUpdate(syncCloudDriveForm(changed)), { Username: 'bob', ExpectedOrigin: 'https://other' })
})

test('409 blocks even while the refresh fails or the server switches back before reconciliation', () => {
  assert.equal(cloudDriveConflict(form, new ApiError(400, 'invalid')), null)
  const conflict = cloudDriveConflict(form, new ApiError(409, 'conflict'))
  assert.ok(conflict)
  assert.deepEqual(conflict.draft, { Username: 'bob' })
  assert.throws(() => buildCloudDriveUpdate(syncCloudDriveForm(conflict)), /同步/)
  const refreshed = refreshCloudDriveForm(conflict, saved)
  assert.throws(() => buildCloudDriveUpdate(refreshed), /同步/)
  assert.deepEqual(buildCloudDriveUpdate(syncCloudDriveForm(refreshed)), { Username: 'bob', ExpectedOrigin: 'https://nas' })
})

test('an explicit new target does not bypass remote drift, and sync discards it with its credentials', () => {
  const target = editCloudDriveForm(form, draft => ({ ...draft, CloudDriveUrl: 'https://draft' }))
  const staged = editCloudDriveForm(target, draft => ({ ...draft, ...credentials }))
  const remote = refreshCloudDriveForm(staged, { ...saved, CloudDriveUrl: 'https://server' })
  assert.ok(cloudDriveNeedsSync(remote))
  assert.throws(() => buildCloudDriveUpdate(remote), /同步/)
  assert.deepEqual(buildCloudDriveUpdate(syncCloudDriveForm(remote)), {
    ExpectedOrigin: 'https://server', Username: 'bob',
  })
})

test('both HTTP operations send the saved origin and preserve a server conflict for reconciliation', async () => {
  const fetchBefore = globalThis.fetch
  const paths: string[] = []
  try {
    globalThis.fetch = async (path, init) => {
      paths.push(String(path))
      assert.equal(init?.method, 'POST')
      assert.deepEqual(JSON.parse(String(init?.body)), {
        ExpectedOrigin: 'https://nas', Username: 'bob', ...credentials,
      })
      return Response.json({ error_code: 'Conflict', message: 'origin changed' }, { status: 409 })
    }
    for (const send of [api.updateCloudDriveConfig, api.testCloudDriveConnection]) {
      await assert.rejects(send(buildCloudDriveUpdate(form)), reason => {
        const blocked = cloudDriveConflict(form, reason)
        return reason instanceof ApiError && reason.code === 'Conflict' && blocked?.conflict === 'refresh'
      })
    }
    assert.deepEqual(paths, ['/Linlang/CloudDrive/Config', '/Linlang/CloudDrive/Test'])
  } finally {
    globalThis.fetch = fetchBefore
  }
})

test('CloudDrive prefetch head size validates string drafts fail-closed and parses valid integers', () => {
  for (const raw of [String(CLOUD_DRIVE_PREFETCH_MIN_MB), '32', String(CLOUD_DRIVE_PREFETCH_MAX_MB)]) {
    assert.equal(validateCloudDrivePrefetch(raw).error, null)
    const edited = editCloudDriveForm(createCloudDriveForm(saved), draft => ({ ...draft, PrefetchHeadMegabytes: raw }))
    assert.equal(buildCloudDriveUpdate(edited).PrefetchHeadMegabytes, Number(raw))
  }
  for (const raw of ['', '   ', '0', '257', '-1', '12.5', 'abc', '1e2']) {
    assert.ok(validateCloudDrivePrefetch(raw).error?.includes('起播预热大小'))
    const edited = editCloudDriveForm(createCloudDriveForm(saved), draft => ({ ...draft, PrefetchHeadMegabytes: raw }))
    assert.throws(() => buildCloudDriveUpdate(edited), /起播预热大小/)
  }
})
