import test from 'node:test'
import assert from 'node:assert/strict'
import { validateNumericDraft, commitNumericDraft, parseLiveIntegerDraft } from '../src/lib/numericInput.js'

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
