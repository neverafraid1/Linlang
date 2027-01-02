import test from 'node:test'
import assert from 'node:assert/strict'
import type { EnhancementGlobalConfig } from '../src/api.js'
import { validateEnhancementNumbers } from '../src/pages/enhancementsLogic.js'

const baseline: EnhancementGlobalConfig = {
  MediaInfoConcurrency: 2,
  MetadataScrapeConcurrency: 3,
  MarkerDetectionConcurrency: 1,
  ExtractRemoteStrmMediaInfo: true,
  RemoteStrmProbeIntervalMs: 500,
  PreferStrmMediainfoSidecar: true,
  PersistMediaInfoMode: 'off',
  EnableChineseSearch: true,
  EnablePinyinSort: true,
  EnableEpisodeCatchUp: true,
  EpisodeCatchUpLookbackDays: 14,
  EpisodeCatchUpRefreshNonChineseTitles: true,
}

test('validateEnhancementNumbers emits sparse patches for changed valid drafts only', () => {
  const untouched = validateEnhancementNumbers(baseline, {})
  assert.deepEqual(untouched.errors, [])
  assert.deepEqual(untouched.patch, {})
  assert.equal(untouched.values.MediaInfoConcurrency, '2')

  const edited = validateEnhancementNumbers(baseline, {
    MediaInfoConcurrency: '4',
    MetadataScrapeConcurrency: '3',
    RemoteStrmProbeIntervalMs: '0',
    EpisodeCatchUpLookbackDays: '90',
  })
  assert.deepEqual(edited.errors, [])
  assert.deepEqual(edited.patch, {
    MediaInfoConcurrency: 4,
    RemoteStrmProbeIntervalMs: 0,
    EpisodeCatchUpLookbackDays: 90,
  })
})

test('validateEnhancementNumbers blocks the entire patch on any invalid numeric draft', () => {
  for (const [key, badValue, label] of [
    ['MediaInfoConcurrency', '0', '媒体探测并发数'],
    ['MediaInfoConcurrency', '17', '媒体探测并发数'],
    ['MetadataScrapeConcurrency', '', '元数据刮削并发数'],
    ['MarkerDetectionConcurrency', '5', '片头 / 缩略图并发数'],
    ['RemoteStrmProbeIntervalMs', '-1', '远程 STRM 探测间隔'],
    ['RemoteStrmProbeIntervalMs', '60001', '远程 STRM 探测间隔'],
    ['EpisodeCatchUpLookbackDays', '1.5', '回溯天数'],
    ['EpisodeCatchUpLookbackDays', 'abc', '回溯天数'],
  ] as const) {
    const result = validateEnhancementNumbers(baseline, {
      MediaInfoConcurrency: '4',
      [key]: badValue,
    })
    assert.equal(result.patch, null, `${key}=${badValue}`)
    assert.ok(result.errors.some(err => err.includes(label)), `${key}=${badValue}: ${result.errors.join('; ')}`)
    assert.equal(result.values[key], badValue)
  }
})

test('validateEnhancementNumbers handles partial mock configs without dirtying omitted fields', () => {
  const partial = {
    MediaInfoConcurrency: 2,
    MetadataScrapeConcurrency: 3,
    MarkerDetectionConcurrency: 1,
    EnableEpisodeCatchUp: true,
  } as EnhancementGlobalConfig
  const result = validateEnhancementNumbers(partial, { MediaInfoConcurrency: '4' })
  assert.deepEqual(result.errors, [])
  assert.deepEqual(result.patch, { MediaInfoConcurrency: 4 })
})
