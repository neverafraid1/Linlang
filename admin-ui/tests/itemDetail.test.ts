import assert from 'node:assert/strict'
import test from 'node:test'
import { metadataChanges, metadataForm } from '../src/components/item-detail/metadataForm.js'
import { matchesSearchProvider, resultProviderLabel } from '../src/components/item-detail/searchProviders.js'

const original = metadataForm({
  Id: '42', Name: 'Example', Type: 'Movie', ProductionYear: 2000, CommunityRating: 8,
  Taglines: ['First', 'Second'], Tags: ['old'], Genres: ['Drama'], LockedFields: ['Overview'],
  ProviderIds: { Tmdb: '12' },
})

test('partial metadata saves preserve untouched lists, provider IDs and field locks', () => {
  assert.equal(original.locked, true)
  assert.equal(original.Tagline, 'First')
  assert.deepEqual(metadataChanges(original, { ...original }), {})
  assert.deepEqual(metadataChanges(original, { ...original, Name: 'Changed' }), { Name: 'Changed' })
  assert.deepEqual(metadataChanges(original, {
    ...original, ProductionYear: null, CommunityRating: 0, Tagline: '', locked: false,
    genresText: 'Drama, Comedy, ,', tagsText: '',
  }), {
    ProductionYear: null, CommunityRating: 0, Tagline: '', Taglines: [], LockData: false,
    LockedFields: [], Genres: ['Drama', 'Comedy'], Tags: [],
  })
})

test('invalid provider edits block the whole metadata save and an explicit clear is retained', () => {
  const changes = (providerIdsText: string) => metadataChanges(original, { ...original, Name: 'Draft', providerIdsText })
  assert.throws(() => changes('{'), /有效的 JSON/)
  for (const value of ['null', '[]', '{"Tmdb":123}', '{"Tvdb":"2","Imdb":false}']) {
    assert.throws(() => changes(value), /值为字符串/)
  }
  assert.deepEqual(changes(''), { Name: 'Draft', ProviderIds: {} })
  assert.deepEqual(changes('{"Tvdb":"2"}'), { Name: 'Draft', ProviderIds: { Tvdb: '2' } })
})

test('identification respects provider aliases before falling back to candidate IDs', () => {
  const result = { Name: 'Candidate', ProviderIds: { Bangumi: '9', Tmdb: '3' } }
  const named = { ...result, SearchProviderName: ' The TVDB ' }
  assert.equal(resultProviderLabel(named), 'TVDB')
  assert.equal(matchesSearchProvider(named, 'TheTVDB'), true)
  assert.equal(matchesSearchProvider(named, 'TheMovieDb'), false)
  assert.equal(matchesSearchProvider(result, 'TheMovieDb'), true)
  assert.equal(resultProviderLabel(result), 'Bangumi')
  assert.equal(matchesSearchProvider(result, 'bgm'), true)
})
