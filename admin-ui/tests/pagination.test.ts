import test from 'node:test'
import assert from 'node:assert/strict'
import { collectAllPages, fallbackNonEmptyPage, pageAfterRemoval } from '../src/lib/pagination.js'

test('collectAllPages advances by actual page lengths and rejects a premature empty page', async () => {
  const offsets: number[] = []
  const pages = [[1, 2], [3], []]
  await assert.rejects(collectAllPages(async (offset, limit) => {
    offsets.push(offset)
    assert.equal(limit, 10)
    return { Items: pages.shift()!, TotalRecordCount: 5 }
  }, 10), /不完整/)
  assert.deepEqual(offsets, [0, 2, 3])
})

test('collectAllPages avoids a second request after an empty or complete first page', async () => {
  for (const items of [[], [1]]) {
    const rows = await collectAllPages(async offset => {
      assert.equal(offset, 0)
      return { Items: items, TotalRecordCount: items.length }
    }, 1)
    assert.deepEqual(rows, items)
  }
})

test('pageAfterRemoval goes back only when removing the final member of a later page', () => {
  assert.equal(pageAfterRemoval(0, 1), 0)
  assert.equal(pageAfterRemoval(3, 1), 2)
  assert.equal(pageAfterRemoval(3, 2), 3)
})

test('fallbackNonEmptyPage computes the last valid non-empty page when a later page becomes empty', () => {
  assert.equal(fallbackNonEmptyPage(0, 0, 0, 50), null)
  assert.equal(fallbackNonEmptyPage(0, 0, 10, 50), null)
  assert.equal(fallbackNonEmptyPage(2, 1, 101, 50), null)
  assert.equal(fallbackNonEmptyPage(2, 0, 0, 50), null)
  assert.equal(fallbackNonEmptyPage(1, 0, 50, 50), 0)
  assert.equal(fallbackNonEmptyPage(3, 0, 51, 50), 1)
  assert.equal(fallbackNonEmptyPage(2, 0, 100, 50), 1)
})

test('pagination includes key 301, and rejects repeated and over-budget pages', async () => {
  const keys = Array.from({ length: 301 }, (_, Id) => ({ Id }))
  const read = async (start: number, limit: number) => ({
    Items: keys.slice(start, start + limit), TotalRecordCount: keys.length,
  })
  assert.deepEqual(await collectAllPages(read, 200), keys)
  await assert.rejects(collectAllPages(read, 200, 1), /上限/)
  await assert.rejects(collectAllPages(() => read(0, 200), 200), /重复/)
})
