import assert from 'node:assert/strict'
import test from 'node:test'
import { api, type IdentificationPreview } from '../src/api.js'
import { identificationReview, metadataRefreshResult } from '../src/lib/identification.js'

const item: IdentificationPreview = {
  Id: '71', Type: 'Movie', Name: '旧片名', ProductionYear: 2004, FileName: '原片.2005.mkv', ParsedYear: 2005,
  ProviderIds: { Tmdb: '42', Imdb: 'tt1999' }, LockData: false, LockedFields: [],
}
const candidate = { Name: '新片名', ProductionYear: 2005, ProviderIds: { Tmdb: '83' } }

test('only an explicit terminal refresh event can confirm the scrape outcome', () => {
  const event = { MessageType: 'MetadataRefreshCompleted', Data: { ItemId: '71', ProviderIds: { Tmdb: '83' } } }
  assert.equal(metadataRefreshResult(event), null)
  assert.equal(metadataRefreshResult({ ...event, Data: { ...event.Data, Status: 'Pending' } }), null)
  assert.equal(metadataRefreshResult({ ...event, Data: { Status: 'Completed' } }), null)
  assert.equal(metadataRefreshResult({ MessageType: 'LibraryChanged', Data: { ...event.Data, Status: 'Completed' } }), null)
  assert.deepEqual(metadataRefreshResult({ ...event, Data: { ItemId: 71, Status: 'Completed' } }), {
    id: '71', status: 'Completed', error: '',
  })
  assert.deepEqual(metadataRefreshResult({ ...event, Data: { ItemId: '71', Status: 'Failed', Error: '无法获取资料' } }), {
    id: '71', status: 'Failed', error: '无法获取资料',
  })
})

test('identification separates filename evidence from current metadata and compares only known fields', () => {
  const review = identificationReview(item, item, { candidate })
  const rows = Object.fromEntries(review.rows)
  assert.equal(rows['原文件'], '原片.2005.mkv')
  assert.equal(rows['文件解析'], '2005 年')
  assert.equal(rows['当前条目'], '旧片名 · 2004 年')
  assert.equal(rows['当前 ID'], 'Tmdb 42 · Imdb tt1999')
  assert.equal(rows['拟用 ID'], 'Tmdb 83')
  assert.equal(rows['候选差异'], '标题、年份')
  assert.equal(review.locked, false)
  assert.equal(review.searchResultType, undefined)
  const incomplete = identificationReview(item, item, { candidate: { ...candidate, Name: item.Name, ProductionYear: null } })
  assert.ok(!incomplete.rows.some(([label]) => label === '候选差异'))
})

test('manual IDs replace the submitted identity without adding old providers or blank inputs', () => {
  const review = identificationReview(item, item, { manualIds: { Tmdb: ' 15 ', Tvdb: ' ' } })
  assert.deepEqual(review.providerIds, { Tmdb: '15' })
  assert.ok(!review.rows.some(([label]) => label === '候选差异'))
  assert.throws(() => identificationReview(item, item, { manualIds: { Tvdb: ' ' } }), /外部 ID/)
})

test('series searches for children use the existing season and episode, never the candidate show title as a child title', () => {
  const ep = { ...item, Type: 'Episode', ParentIndexNumber: 0, IndexNumber: 2, ParsedSeason: 1, ParsedEpisode: 3 }
  const review = identificationReview(ep, ep, { candidate })
  const rows = Object.fromEntries(review.rows)
  assert.equal(rows['当前条目'], '旧片名 · 2004 年 · 第 0 季 · 第 2 集')
  assert.equal(rows['文件解析'], '2005 年 · 第 1 季 · 第 3 集')
  assert.equal(rows['候选剧集'], '新片名 · 2005')
  assert.equal(rows['剧集 ID'], 'Tmdb 83')
  assert.equal(rows['候选差异'], undefined)
  assert.equal(review.searchResultType, 'Series')
  assert.equal(identificationReview(ep, ep, { manualIds: { Tvdb: '3' } }).searchResultType, undefined)
  const season = { ...item, Type: 'Season', IndexNumber: 4 }
  assert.equal(identificationReview(season, season, { candidate }).searchResultType, 'Series')
  const series = { ...item, Type: 'Series' }
  assert.ok(identificationReview(series, series, { candidate }).scope.includes('重置剧集目录'))
})

test('whole-item and field locks make the preview read-only, and incomplete or unrelated previews are rejected', () => {
  for (const locks of [{ LockData: true }, { LockedFields: ['ProviderIds'] }, { LockedFields: ['ProductionYear', 'Images'] }]) {
    const review = identificationReview(item, { ...item, ...locks }, { candidate })
    assert.equal(review.locked, true)
    assert.equal(Object.fromEntries(review.rows)['已锁定'], locks.LockedFields?.join('、') || '整项')
  }
  for (const invalid of [{ Id: '72' }, { Type: 'Series' }, { LockedFields: [''] }, { LockData: undefined }]) {
    assert.throws(() => identificationReview(item, { ...item, ...invalid } as IdentificationPreview, { candidate }), /无法核对/)
  }
})

test('the editor identification preview is read-only and an unavailable preview never submits an apply', async () => {
  const fetch = globalThis.fetch
  const storage = Object.getOwnPropertyDescriptor(globalThis, 'localStorage')
  const calls: string[] = []
  try {
    const auth = JSON.stringify({ token: 'mock', userId: 'admin', serverId: 'server', epoch: '1' })
    Object.defineProperty(globalThis, 'localStorage', {
      configurable: true,
      value: { getItem: (key: string) => (key === 'linlang-auth' ? auth : null) },
    })
    globalThis.fetch = async (path, init) => {
      calls.push(`${init?.method} ${path}`)
      if (calls.length === 1) return Response.json(item)
      return new Response('预览失败', { status: 503 })
    }
    assert.deepEqual(await api.getIdentificationPreview('71'), item)
    await assert.rejects(api.getIdentificationPreview('72'), /预览失败/)
    assert.deepEqual(calls, [
      'GET /Items/71/MetadataEditor?Fields=Identification',
      'GET /Items/72/MetadataEditor?Fields=Identification',
    ])
  } finally {
    globalThis.fetch = fetch
    if (storage) Object.defineProperty(globalThis, 'localStorage', storage)
    else Reflect.deleteProperty(globalThis, 'localStorage')
  }
})
