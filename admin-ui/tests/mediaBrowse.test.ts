import assert from 'node:assert/strict'
import test from 'node:test'
import { browseParams, includeTypesForLibrary } from '../src/pages/media/browseParams.js'

const library = { Id: '12', Name: 'Shows', CollectionType: 'tvshows' }
const view = {
  page: 2, activeLibrary: library, requestedLibraryId: library.Id, userId: '7',
  search: '', sortBy: 'ProductionYear', sortOrder: 'Descending',
}

test('browsing keeps the requested library and page while the library list is loading', () => {
  const params = browseParams({ ...view, activeLibrary: null })
  assert.equal(params.ParentId, '12')
  assert.equal(params.StartIndex, 100)
  assert.equal(params.Limit, 50)
  assert.equal(params.UserId, '7')
  assert.equal(params.IncludeItemTypes, 'Movie,Series')
  assert.equal(browseParams(view).IncludeItemTypes, 'Series')
  assert.equal(includeTypesForLibrary({ ...library, CollectionType: 'boxsets' }), 'BoxSet')
  const search = browseParams({ ...view, search: 'episode' })
  assert.equal(search.SearchTerm, 'episode')
  assert.equal(search.Recursive, true)
  assert.equal(search.IncludeItemTypes, 'Movie,Series,Season,Episode')
})

test('series and season browsing uses the route parent and ascending episode order', () => {
  for (const [parentType, childType] of [['Series', 'Season'], ['Season', 'Episode']]) {
    const params = browseParams({ ...view, parentType, parentId: '55' })
    assert.equal(params.ParentId, '55')
    assert.equal(params.IncludeItemTypes, childType)
    assert.equal(params.SortBy, 'IndexNumber')
    assert.equal(params.SortOrder, 'Ascending')
    assert.equal(params.Recursive, false)
  }
})

test('box sets preserve server order and unrestricted child types until sorting is requested', () => {
  const box = { ...view, parentType: 'BoxSet', parentId: '8' }
  const params = browseParams({ ...box, sortBy: 'Default' })
  assert.equal(params.ParentId, '8')
  for (const key of ['SortBy', 'SortOrder', 'IncludeItemTypes']) assert.equal(key in params, false)
  const sorted = browseParams(box)
  assert.equal(sorted.SortBy, view.sortBy)
  assert.equal(sorted.SortOrder, view.sortOrder)
})
