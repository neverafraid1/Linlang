import test from 'node:test'
import assert from 'node:assert/strict'
import type { BackupStatus } from '../src/api.js'
import { ApiError, NetworkError, responseError } from '../src/lib/httpError.js'
import {
  backupControls, observeBackup, submitBackupOnce, track, type BackupState, type Submission,
} from '../src/pages/backupMonitorLogic.js'

const idle: BackupStatus = {
  Operation: null, Running: false, StartedAt: null, CompletedAt: null, BackupName: null, Message: null,
}
const restore: BackupStatus = { ...idle, Operation: 'restore', BackupName: 'test.gz', Running: true, StartedAt: 'now' }
const submission: Submission = {
  phase: 'submitting', expected: { kind: 'intent', restoreName: 'test.gz', previousStart: 'old' },
}

test('Linlang supervision 503 and definite 4xx release controls and show the server message', async () => {
  const unavailable = await responseError(new Response(JSON.stringify({
    error_code: 'ServiceUnavailable', message: 'Server restart control is unavailable',
  }), { status: 503 }))
  for (const reason of [unavailable, ...[400, 403, 409, 429, 499].map(code => new ApiError(code, 'bad archive'))]) {
    const result = await submitBackupOnce(submission, async () => { throw reason })
    assert.equal(result.accepted, false)
    assert.equal(result.state.phase, 'rejected')
    const controls = backupControls(result.state)
    assert.equal(controls.problem, reason.message)
    assert.equal(controls.busy, false)
    assert.equal(controls.restoring, false)
  }
})

test('ambiguous responses verify a bounded number of reads, then require explicit idle reconciliation without reposting', async () => {
  for (const reason of [new NetworkError(), ...[408, 502, 503, 504].map(code => new ApiError(code, 'proxy')),
    new ApiError(503, 'unrelated', 'Other')]) {
    let posts = 0
    const result = await submitBackupOnce(submission, async () => { posts++; throw reason })
    let state: BackupState = result.state
    for (let read = 0; read < 5; read++) {
      assert.ok(state.phase === 'tracking')
      assert.equal(backupControls(state).restoring, true)
      const decision = observeBackup(state, read === 0 ? { ...restore, Running: false, StartedAt: 'old' } : idle)
      assert.equal(decision.refresh, undefined)
      state = decision.state
    }
    assert.ok(state.phase === 'unresolved' && state.canReconcile)
    assert.equal(backupControls(state).busy, true)
    const checking = track(state.expected)
    const running = observeBackup(checking, { ...restore, BackupName: 'other.gz' }, true)
    assert.equal(backupControls(running.state).canReconcile, false)
    assert.equal(running.refresh, undefined)
    const reconciled = observeBackup(checking, idle, true)
    assert.equal(reconciled.refresh, 'preserve')
    assert.equal(reconciled.state.phase, 'idle')
    assert.ok(backupControls(reconciled.state).notice?.includes('未确认'))
    assert.equal(backupControls(reconciled.state).restoring, false)
    assert.equal(posts, 1)
  }
})

test('a malformed restore response remains guarded until a matching terminal record is seen', async () => {
  const { state } = await submitBackupOnce(submission, async () => undefined)
  assert.ok(state.phase === 'tracking')
  const failed = observeBackup(state, { ...restore, Running: false, Message: 'Backup operation failed' })
  assert.equal(failed.refresh, 'preserve')
  assert.ok(backupControls(failed.state).problem?.includes('恢复失败'))
  const completed = observeBackup(state, { ...restore, Running: false, Message: 'Restore completed' })
  assert.equal(completed.refresh, 'discard')
})

test('confirmed restore waits for restart, then refreshes before releasing the guard', async () => {
  const { state } = await submitBackupOnce(submission, async () => restore)
  assert.ok(state.phase === 'tracking')
  const running = observeBackup(state, restore)
  assert.ok(running.state.phase === 'tracking')
  const restarting = { ...restore, Running: false, Message: 'Restore completed. Server is restarting' }
  const waiting = observeBackup(running.state, restarting)
  assert.ok(waiting.state.phase === 'awaiting_restart')
  assert.equal(backupControls(waiting.state).restoring, true)
  const limit = observeBackup({ ...waiting.state, checks: 20 }, restarting)
  assert.equal(limit.state.phase, 'unresolved')
  assert.equal(backupControls(limit.state).canReconcile, false)
  const restarted = observeBackup(waiting.state, idle)
  assert.equal(restarted.refresh, 'discard')
  assert.equal(restarted.state.phase, 'idle')
  assert.equal(backupControls(restarted.state).busy, false)
})

test('malformed and running status cannot authorize a reconciliation refresh', () => {
  const check = track(submission.expected)
  for (const status of [{ ...idle, Running: true }, { ...idle, Operation: 'unknown' }, { ...restore, StartedAt: null }]) {
    assert.throws(() => observeBackup(check, status, true), /无法识别/)
  }
  const resumed = observeBackup(check, restore, true)
  assert.equal(resumed.refresh, undefined)
  assert.equal(resumed.state.phase, 'tracking')
  assert.equal(backupControls(resumed.state).restoring, true)
})

test('archive publication can add the name to an already tracked backup', async () => {
  const operation = { ...idle, StartedAt: 'new', Running: true, Operation: 'backup' }
  const result = await submitBackupOnce({ phase: 'submitting', expected: { kind: 'intent' } }, async () => operation)
  assert.ok(result.state.phase === 'tracking')
  const finished = observeBackup(result.state, { ...operation, Running: false, BackupName: 'published.tar.gz' })
  assert.deepEqual(finished.state, { phase: 'idle' })
  assert.equal(finished.refresh, undefined)
})
