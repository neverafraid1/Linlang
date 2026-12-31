import test from 'node:test'
import assert from 'node:assert/strict'
import {
  commitQuery, failQuery, initialQuery, queryResults, selectedOnPage, startQuery,
} from '../src/lib/paginatedQuery.js'

const alice = { queryKey: 'user=alice', page: 0 }
const bob = { queryKey: 'user=bob', page: 0 }
const rows = [{ Id: '1', Name: 'first' }]
const committed = initialQuery({ ...alice, items: rows, total: 51 })

test('different filters and pages hide the previous history even before the next request starts', () => {
  assert.ok(queryResults(committed, alice).canAct)
  for (const target of [bob, { ...alice, page: 1 }]) {
    const pending = startQuery(committed, target)
    const failed = failQuery(pending, target, 'unavailable')
    for (const state of [committed, pending, failed]) {
      const view = queryResults(state, target)
      assert.equal(view.current, null)
      assert.equal(view.canAct, false)
      assert.equal(view.isStale, true)
      assert.equal(view.hasCurrentResults, false)
    }
    assert.equal(queryResults(failed, target).error, 'unavailable')
    assert.equal(queryResults(failed, alice).error, '')
  }
})

test('filter changes hide summary totals and grouped media while matching cached snapshots retain their page', () => {
  const summary = initialQuery({ ...alice, items: { TotalPlays: 100 }, total: 100 })
  assert.equal(queryResults(failQuery(startQuery(summary, bob), bob, 'failed'), bob).current, null)
  const media = { queryKey: 'library=3', page: 2 }
  const cached = initialQuery({ ...media, items: { grid: rows, sections: [] }, total: 104 })
  const failed = failQuery(startQuery(cached, media), media, 'failed')
  const view = queryResults(failed, media)
  assert.equal(view.current?.page, 2)
  assert.equal(view.current?.items.grid, rows)
  assert.equal(view.canAct, false)
  for (const queryKey of ['parent=5', 'sort=Date', 'search=other']) {
    const next = { queryKey, page: 2 }
    assert.equal(queryResults(failQuery(startQuery(cached, next), next, 'failed'), next).current, null)
  }
})

test('late commits and failures cannot own a newer request even when the same query is retried', () => {
  const retry = { ...bob }
  const pending = startQuery(startQuery(committed, bob), retry)
  const data = { items: [], total: 0 }
  assert.equal(commitQuery(pending, bob, data), pending)
  assert.equal(failQuery(pending, bob, 'old'), pending)
  const accepted = commitQuery(pending, retry, data)
  assert.deepEqual(queryResults(accepted, retry).current, { ...retry, ...data })
  assert.equal(queryResults(accepted, retry).isStale, false)
  assert.equal(failQuery(accepted, retry, 'too late'), accepted)
})

test('playlist targets must be named and present on the committed master page', () => {
  const selected = selectedOnPage(rows, '1')
  assert.equal(selected, rows[0])
  assert.equal(selectedOnPage(rows, null), null)
  assert.equal(selectedOnPage([{ Id: '1', Name: '  ' }], '1'), null)
  const page = { ...alice, page: 1 }
  const changed = commitQuery(startQuery(committed, page), page, { items: [{ Id: '2', Name: 'other' }], total: 51 })
  assert.equal(selectedOnPage(queryResults(changed, page).current?.items ?? [], '1'), null)
  const refreshed = commitQuery(startQuery(committed, alice), alice, { items: [], total: 0 })
  assert.equal(selectedOnPage(queryResults(refreshed, alice).current?.items ?? [], '1'), null)
})
