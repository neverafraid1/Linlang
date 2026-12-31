import test from 'node:test'
import assert from 'node:assert/strict'
import { validateServerNumbers } from '../src/pages/server-settings/serverSettingsLogic.js'

const cfg = { ServerName: 'server', ScanDeleteProtectMinItems: 50, ScanDeleteProtectMaxRatioPercent: 20 }

test('an invalid scanner draft blocks the entire patch across section and baseline changes', () => {
  for (const raw of ['', 'abc', '1.5', '-1', '200']) {
    const draft = { ScanDeleteProtectMaxRatioPercent: raw, LogFileRetentionDays: '30' }
    for (const baseline of [cfg, { ...cfg, ServerName: 'refreshed' }]) {
      const result = validateServerNumbers(baseline, draft)
      assert.equal(result.patch, null)
      assert.equal(result.ratioDisabled, false)
      assert.equal(result.values.ScanDeleteProtectMaxRatioPercent, raw)
      assert.ok(result.errors[0].includes('删除比例'))
    }
  }
})

test('explicit 100 warns, both endpoints are valid and unchanged defaults stay out of the patch', () => {
  const result = validateServerNumbers(cfg, { ScanDeleteProtectMaxRatioPercent: '100', ScanDeleteProtectMinItems: '1000000' })
  assert.equal(result.ratioDisabled, true)
  assert.deepEqual(result.patch, { ScanDeleteProtectMaxRatioPercent: 100, ScanDeleteProtectMinItems: 1000000 })
  assert.deepEqual(validateServerNumbers(cfg, { ScanDeleteProtectMinItems: '0' }).patch, { ScanDeleteProtectMinItems: 0 })
  assert.deepEqual(validateServerNumbers(cfg, { ScanDeleteProtectMaxRatioPercent: '20' }).patch, {})
  for (const raw of ['1000001', '', '1.2', '-1']) {
    assert.equal(validateServerNumbers(cfg, { ScanDeleteProtectMinItems: raw }).patch, null)
  }
  assert.equal(validateServerNumbers(cfg, { DatabaseMaxConnections: '201' }).patch, null)
})
