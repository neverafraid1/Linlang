import test from 'node:test'
import assert from 'node:assert/strict'
import { api, type VirtualEpisode } from '../src/api.js'

test('virtual episodes request only the selected series, kind and page for the signed-in viewer', async () => {
  const originalFetch = globalThis.fetch
  const storage = Object.getOwnPropertyDescriptor(globalThis, 'localStorage')
  const calls: URL[] = []
  const episode: VirtualEpisode = {
    Type: 'Episode', LocationType: 'Virtual', SeriesId: '52',
    ParentIndexNumber: 2, IndexNumber: 8, PremiereDate: '2026-10-09T00:00:00.0000000Z',
  }
  try {
    const auth = JSON.stringify({ token: 'test', userId: 'viewer', serverId: 'server', epoch: '1' })
    Object.defineProperty(globalThis, 'localStorage', {
      configurable: true,
      value: { getItem: (key: string) => (key === 'linlang-auth' ? auth : null) },
    })
    globalThis.fetch = async (path, init) => {
      const url = new URL(String(path), 'http://localhost')
      calls.push(url)
      assert.equal(init?.method, 'GET')
      assert.ok(new Headers(init?.headers).get('X-Emby-Authorization')?.includes('Token="test"'))
      if (url.searchParams.get('ParentId') === '53') {
        return new Response(JSON.stringify({ Message: '不可见' }), { status: 403 })
      }
      return new Response(JSON.stringify(url.pathname === '/Shows/Missing'
        ? { Items: [episode], TotalRecordCount: 51 }
        : { Items: [], TotalRecordCount: 0 }))
    }

    const missing = await api.getVirtualEpisodes('Missing', '52', 50, 50)
    assert.deepEqual(missing, { Items: [episode], TotalRecordCount: 51 })
    assert.equal(calls.length, 1)
    assert.equal(calls[0].pathname, '/Shows/Missing')
    assert.deepEqual(Object.fromEntries(calls[0].searchParams), {
      ParentId: '52', UserId: 'viewer', StartIndex: '50', Limit: '50', EnableImages: 'false',
    })
    const upcoming = await api.getVirtualEpisodes('Upcoming', '52', 0, 50)
    assert.deepEqual(upcoming, { Items: [], TotalRecordCount: 0 })
    assert.equal(calls[1].pathname, '/Shows/Upcoming')
    assert.equal(calls[1].searchParams.get('StartIndex'), '0')

    // A missing ParentId would silently widen the request to every visible series.
    await assert.rejects(api.getVirtualEpisodes('Missing', ' ', 0, 50), /缺少剧集 ID/)
    assert.equal(calls.length, 2)
    await assert.rejects(api.getVirtualEpisodes('Upcoming', '53', 0, 50), /不可见/)
    assert.equal(calls.length, 3)
  } finally {
    globalThis.fetch = originalFetch
    if (storage) Object.defineProperty(globalThis, 'localStorage', storage)
    else Reflect.deleteProperty(globalThis, 'localStorage')
  }
})
