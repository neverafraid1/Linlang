import test from 'node:test'
import assert from 'node:assert/strict'
import { api } from '../src/api.js'
import { collectAllPages } from '../src/lib/pagination.js'
import { createRequestSlot } from '../src/lib/requestSlot.js'

test('RequestSlot aborts superseded requests and rejects out-of-order completions', async () => {
  const sampleSlot = createRequestSlot()
  const applied: string[] = []

  const req1 = sampleSlot.begin()
  const req2 = sampleSlot.begin()
  assert.equal(req1.signal.aborted, true)
  assert.equal(req1.isCurrent(), false)
  assert.equal(req2.signal.aborted, false)
  assert.equal(req2.isCurrent(), true)
  assert.ok(req2.revision > req1.revision)

  // Simulate req2 resolving before req1 resolves out of order.
  if (req2.isCurrent()) applied.push('json')
  if (req1.isCurrent()) applied.push('multipart')
  assert.deepEqual(applied, ['json'])

  // Closing/invalidating the slot aborts the active request and blocks late writes.
  sampleSlot.invalidate()
  assert.equal(req2.signal.aborted, true)
  assert.equal(req2.isCurrent(), false)
})

test('shared delivery revision drops reads that started before a clear or newer refresh', () => {
  const deliverySlot = createRequestSlot()
  let deliveries = ['initial']

  const listRead = deliverySlot.begin()
  const manualRefresh = deliverySlot.begin()
  assert.equal(listRead.signal.aborted, true)
  assert.equal(listRead.isCurrent(), false)

  // User clicks Clear while manualRefresh is still in flight.
  deliverySlot.invalidate()
  assert.equal(manualRefresh.signal.aborted, true)
  assert.equal(manualRefresh.isCurrent(), false)

  // Another read starts while DELETE is in flight, then DELETE finishes and invalidates again.
  const midClearRead = deliverySlot.begin()
  deliverySlot.invalidate()
  deliveries = []
  assert.equal(midClearRead.signal.aborted, true)
  assert.equal(midClearRead.isCurrent(), false)

  // Late responses from any earlier read cannot repopulate cleared deliveries.
  if (listRead.isCurrent()) deliveries = ['stale-list']
  if (manualRefresh.isCurrent()) deliveries = ['stale-refresh']
  if (midClearRead.isCurrent()) deliveries = ['stale-mid-clear']
  assert.deepEqual(deliveries, [])

  // A post-clear test refresh starts after clear and succeeds cleanly.
  const postClearRead = deliverySlot.begin()
  assert.equal(postClearRead.isCurrent(), true)
  if (postClearRead.isCurrent()) deliveries = ['fresh-test']
  assert.deepEqual(deliveries, ['fresh-test'])

  // Dispose works cleanly and slot remains usable if StrictMode remounts.
  deliverySlot.dispose()
  assert.equal(postClearRead.isCurrent(), false)
  const remounted = deliverySlot.begin()
  assert.equal(remounted.isCurrent(), true)
})

test('webhook API methods and collectAllPages propagate AbortSignal to fetch', async () => {
  const originalFetch = globalThis.fetch
  const signals: Array<AbortSignal | null | undefined> = []
  try {
    globalThis.fetch = async (_path, init) => {
      signals.push(init?.signal)
      return Response.json({ Items: [], TotalRecordCount: 0 })
    }
    const controller = new AbortController()
    await api.getWebhookSample(true, controller.signal)
    await api.getWebhookDeliveries(controller.signal)
    await api.getNotificationTypes(controller.signal)
    await api.getConfiguredNotifications(controller.signal)
    await collectAllPages(api.getUsers, 200, 500, controller.signal)
    assert.equal(signals.length, 5)
    assert.ok(signals.every(signal => signal === controller.signal))

    controller.abort()
    await assert.rejects(
      collectAllPages(api.getUsers, 200, 500, controller.signal),
      err => (err instanceof Error || err instanceof DOMException) && err.name === 'AbortError',
    )
  } finally {
    globalThis.fetch = originalFetch
  }
})

test('coverGenerator.getConfig propagates AbortSignal and configSlot.invalidate blocks late GET overwrites', async () => {
  const originalFetch = globalThis.fetch
  const storage = Object.getOwnPropertyDescriptor(globalThis, 'localStorage')
  const signals: Array<AbortSignal | null | undefined> = []
  try {
    Object.defineProperty(globalThis, 'localStorage', {
      configurable: true,
      value: { getItem: () => null, setItem: () => undefined, removeItem: () => undefined },
    })
    globalThis.fetch = async (_path, init) => {
      signals.push(init?.signal)
      return Response.json({ Fonts: [{ Id: 'old' }], Targets: [] })
    }

    const configSlot = createRequestSlot()
    let activeFonts = ['initial']
    const staleLoad = configSlot.begin()
    const pendingGet = api.coverGenerator.getConfig(staleLoad.signal)
    assert.equal(signals[0], staleLoad.signal)
    assert.equal(staleLoad.signal.aborted, false)

    // User uploads a font or saves config before the initial/refresh GET finishes.
    configSlot.invalidate()
    activeFonts = ['uploaded-custom-font']
    assert.equal(staleLoad.signal.aborted, true)
    assert.equal(staleLoad.isCurrent(), false)

    const lateResult = await pendingGet
    if (staleLoad.isCurrent()) {
      activeFonts = lateResult.Fonts.map(f => f.Id)
    }
    assert.deepEqual(activeFonts, ['uploaded-custom-font'])
  } finally {
    globalThis.fetch = originalFetch
    if (storage) Object.defineProperty(globalThis, 'localStorage', storage)
    else Reflect.deleteProperty(globalThis, 'localStorage')
  }
})
