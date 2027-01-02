import test from 'node:test'
import assert from 'node:assert/strict'
import { DEFAULT_LIBRARY_OPTIONS, type LibraryOptions, type TypeOption } from '../src/types/library.js'
import { applyLibraryNumericDrafts, imageOptionDraftKey } from '../src/lib/libraryOptions.js'

const baseOptions: LibraryOptions = {
  ...DEFAULT_LIBRARY_OPTIONS,
  SampleIgnoreSize: 300 * 1024 * 1024,
  ImportCollections: true,
  MinCollectionItems: 2,
}

test('applyLibraryNumericDrafts validates sample threshold and collection floor fail-closed', () => {
  const unchanged = applyLibraryNumericDrafts(baseOptions, 'movies', {})
  assert.equal(unchanged.options, baseOptions)
  assert.deepEqual(unchanged.errors, [])

  const updated = applyLibraryNumericDrafts(baseOptions, 'movies', {
    sampleIgnoreMb: '512',
    minCollectionItems: '5',
  })
  assert.deepEqual(updated.errors, [])
  assert.equal(updated.options?.SampleIgnoreSize, 512 * 1024 * 1024)
  assert.equal(updated.options?.MinCollectionItems, 5)

  for (const bad of ['', ' ', '-1', '4097', '12.5', 'abc']) {
    const res = applyLibraryNumericDrafts(baseOptions, 'movies', { sampleIgnoreMb: bad })
    assert.equal(res.options, null, bad)
    assert.ok(res.errors[0]?.includes('忽略样片阈值'))
  }

  for (const bad of ['', '0', '21', '2.5', 'bad']) {
    const res = applyLibraryNumericDrafts(baseOptions, 'movies', { minCollectionItems: bad })
    assert.equal(res.options, null, bad)
    assert.ok(res.errors[0]?.includes('合集最少电影数'))
  }
})

test('applyLibraryNumericDrafts preserves extra server properties and unknown image rows', () => {
  const customRow = { Type: 'StudioCustom', Limit: 1, MinWidth: 0, Extra: 7 }
  const primaryRow = { Type: 'primary', Limit: 1, MinWidth: 30, Extra: true }
  const episode: TypeOption & { Extra?: string } = {
    Type: 'Episode',
    MetadataFetchers: [],
    MetadataFetcherOrder: [],
    ImageFetchers: ['Image Capture', 'Server plugin'],
    ImageFetcherOrder: ['Image Capture', 'Server plugin'],
    ImageOptions: [customRow, primaryRow],
    Extra: 'keep',
  }
  const studioType: TypeOption & { Extra?: number } = {
    Type: 'StudioType',
    MetadataFetchers: [],
    MetadataFetcherOrder: [],
    ImageFetchers: [],
    ImageFetcherOrder: [],
    ImageOptions: [],
    Extra: 1,
  }
  const options: LibraryOptions = { ...baseOptions, TypeOptions: [studioType, episode] }

  const valid = applyLibraryNumericDrafts(options, 'tvshows', {
    imageOptions: {
      [imageOptionDraftKey('Episode', 'Primary')]: { Limit: '4', MinWidth: '640' },
    },
  })
  assert.deepEqual(valid.errors, [])
  assert.deepEqual(valid.options?.TypeOptions, [
    studioType,
    {
      ...episode,
      ImageOptions: [customRow, { ...primaryRow, Limit: 4, MinWidth: 640 }],
    },
  ])

  for (const [field, bad] of [
    ['Limit', ''],
    ['Limit', '11'],
    ['Limit', 'abc'],
    ['MinWidth', '-1'],
    ['MinWidth', '7681'],
    ['MinWidth', '100.5'],
  ] as const) {
    const failed = applyLibraryNumericDrafts(options, 'tvshows', {
      imageOptions: {
        [imageOptionDraftKey('Episode', 'Primary')]: { [field]: bad },
      },
    })
    assert.equal(failed.options, null, `${field}=${bad}`)
    assert.ok(failed.errors[0]?.includes('单集'))
  }
})
