import test from 'node:test'
import assert from 'node:assert/strict'
import { mapSettledWithConcurrency } from '../src/concurrency.js'

test('mapSettledWithConcurrency bounds parallelism, preserves order, and isolates failures', async () => {
  let active = 0
  let maxActive = 0
  const inputs = [1, 2, 3, 4, 5, 6]

  const results = await mapSettledWithConcurrency(inputs, 2, async (value) => {
    active += 1
    maxActive = Math.max(maxActive, active)
    await Promise.resolve()
    active -= 1
    if (value === 3) throw new Error('boom-3')
    return value * 10
  })

  assert.equal(maxActive, 2, `expected max concurrency <= 2, got ${maxActive}`)
  assert.equal(results.length, 6)
  assert.deepEqual(results[0], { status: 'fulfilled', value: 10 })
  assert.deepEqual(results[1], { status: 'fulfilled', value: 20 })
  assert.equal(results[2].status, 'rejected')
  assert.deepEqual(results[5], { status: 'fulfilled', value: 60 })
})
