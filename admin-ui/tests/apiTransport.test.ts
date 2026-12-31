import test from 'node:test'
import assert from 'node:assert/strict'
import { api } from '../src/api.js'

test('device info allows an empty body, required JSON rejects it, and void commands accept it', async () => {
  const original = globalThis.fetch
  try {
    for (const status of [200, 204]) {
      globalThis.fetch = async () => new Response(null, { status })
      assert.equal(await api.getDeviceInfo('missing'), null)
      await assert.rejects(api.getLibraries(), /空响应/)
      assert.equal(await api.deleteDevice('missing'), undefined)
    }
    globalThis.fetch = async () => Response.json({ Id: 'found' })
    assert.equal((await api.getDeviceInfo('found'))?.Id, 'found')
    globalThis.fetch = async () => new Response('bad')
    await assert.rejects(api.getDeviceInfo('broken'), /无效的 JSON/)
  } finally {
    globalThis.fetch = original
  }
})

test('migration jobs use the registered GET route with encoded cursor and limit', async () => {
  const original = globalThis.fetch
  const calls: string[] = []
  try {
    globalThis.fetch = async (path, init) => {
      calls.push(`${init?.method} ${path}`)
      return Response.json([])
    }
    await api.getEmbyImportJobs()
    await api.getEmbyImportJobs({ limit: 100 })
    await api.getEmbyImportJobs({ cursor: 'cursor&value', limit: 25 })
    assert.deepEqual(calls, [
      'GET /Linlang/Import/Emby',
      'GET /Linlang/Import/Emby?Limit=100',
      'GET /Linlang/Import/Emby?Limit=25&Cursor=cursor%26value',
    ])
  } finally {
    globalThis.fetch = original
  }
})
