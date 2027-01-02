import test from 'node:test'
import assert from 'node:assert/strict'
import {
  commitNumericDraft,
  parseLiveIntegerDraft,
  validateNumericDraft,
  validateNumericFields,
} from '../src/lib/numericInput.js'

test('parseLiveIntegerDraft allows empty or partial edits without snapping back and commits in-range integers', () => {
  // Backspace to empty must return null so input stays empty while typing
  assert.equal(parseLiveIntegerDraft('', 1, 256), null)
  assert.equal(parseLiveIntegerDraft('   ', 1, 256), null)
  // Out-of-range intermediate digit while typing toward a larger number (e.g. typing "5" on the way to "50")
  assert.equal(parseLiveIntegerDraft('5', 10, 100), null)
  assert.equal(parseLiveIntegerDraft('50', 10, 100), 50)
  // Reject non-integer input
  assert.equal(parseLiveIntegerDraft('12.5', 1, 100), null)
  assert.equal(parseLiveIntegerDraft('abc', 1, 100), null)
  // Negative range support
  assert.equal(parseLiveIntegerDraft('-', -720, 840), null)
  assert.equal(parseLiveIntegerDraft('-300', -720, 840), -300)
})

test('blur never turns an invalid draft into a boundary or fallback policy', () => {
  for (const raw of ['', ' ', 'abc', '1.5', '-', '1e2', '-1', '200', '999999999999999999999']) {
    assert.equal(commitNumericDraft(raw, 0, 100, 0), null)
    const result = validateNumericDraft(raw, 0, 100)
    assert.ok(result.error)
    assert.equal(result.value, null)
  }
  assert.deepEqual(validateNumericDraft('100', 0, 100), { value: 100, error: null })
  assert.equal(commitNumericDraft('0', 0, 3650, 7), 0)
})

test('validateNumericDraft formats optional field label prefixes on error', () => {
  assert.deepEqual(validateNumericDraft('30', 1, 60, '超时（秒）'), { value: 30, error: null })
  assert.deepEqual(validateNumericDraft('0', 1, 60, '超时（秒）'), {
    value: null,
    error: '超时（秒）：请输入 1 到 60 之间的整数',
  })
})

test('validateNumericFields supports sparse (default) and non-sparse draft modes fail-closed', () => {
  const fields = {
    TimeoutMs: { label: '超时（ms）', min: 500, max: 15000, initial: 1000 },
    MaxRetries: { label: '最大重试次数', min: 0, max: 10, initial: 3 },
  } as const
  const baseline = { TimeoutMs: 3000 }

  // Sparse default: omits unchanged drafts and falls back to spec initial when omitted in baseline
  const sparse = validateNumericFields(fields, baseline, { TimeoutMs: '3000', MaxRetries: '5' })
  assert.deepEqual(sparse, {
    values: { TimeoutMs: '3000', MaxRetries: '5' },
    errors: [],
    fieldErrors: {},
    patch: { MaxRetries: 5 },
  })

  // Non-sparse: includes all valid edited drafts even when equal to baseline, skips untouched keys
  const nonSparse = validateNumericFields(
    fields,
    { TimeoutMs: 3000, MaxRetries: 3 },
    { TimeoutMs: '3000' },
    { sparse: false },
  )
  assert.deepEqual(nonSparse, {
    values: { TimeoutMs: '3000', MaxRetries: '3' },
    errors: [],
    fieldErrors: {},
    patch: { TimeoutMs: 3000 },
  })

  // Fail-closed: any invalid field nullifies the entire patch and records fieldErrors
  const failed = validateNumericFields(fields, baseline, { TimeoutMs: '400', MaxRetries: '5' })
  assert.equal(failed.patch, null)
  assert.deepEqual(failed.errors, ['超时（ms）：请输入 500 到 15000 之间的整数'])
  assert.equal(failed.fieldErrors.TimeoutMs, '超时（ms）：请输入 500 到 15000 之间的整数')
})
