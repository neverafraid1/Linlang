/// <reference path="../../tests/node-test.d.ts" />
import test from 'node:test'
import assert from 'node:assert/strict'
import { api, type ArchiveQualityProfileConfig } from '../api.js'
import { ARCHIVE_EVENTS, buildNotificationPayload, emptyEditor, emptyTelegramEditor } from './webhookLogic.js'
import {
  allowedResolveActions, archiveRoute, buildResolution, canReviewJob, decisionLabel, diffEvidence, dimensionLabels, evidenceText,
  formatDiagnostic, importAllowed, initialReviewTarget, jobStatuses, newTask, profilePreset, resolveSelectedReviewTarget,
  scoreDelta, singleBucket, taskRequest, validateTaskLimits,
} from './archiveLogic.js'
import { invalidFormMessage, revealInvalidFormControl, type DetailsLikeElement, type InvalidFormControlElement } from './archive/formValidation.js'
import { filenamePreview } from './archive/previewLogic.js'

test('task score thresholds include equal endpoints and exclude non-finite values', () => {
  for (const [tie, margin] of [[0, 0], [0.5, 1], [100, 100]]) {
    assert.equal(validateTaskLimits(tie, margin, 300), '')
  }
  for (const [tie, margin] of [[1, 0], [-1, 0], [0, 101], [NaN, 2], [3, Infinity]]) {
    assert.ok(validateTaskLimits(tie, margin, 300).includes('平局'))
  }
})

test('poll interval is always an integer between 60 and 86400, including when disabled', () => {
  for (const value of [60, 86400]) assert.equal(validateTaskLimits(0, 1, value), '')
  for (const value of [0, 59, 86401, 60.1, NaN]) assert.ok(validateTaskLimits(0, 1, value).includes('刷新'))
})

test('task edits omit server fields and retain the stored secret by default', () => {
  const request = newTask()
  const view = { ...request, Id: 'id', HasWebhookSecret: true, LastRunAt: null, UpdatedAt: '', CreatedAt: '' }
  assert.deepEqual(taskRequest(view), request)
  assert.equal('WebhookSecret' in taskRequest(view), false)
  assert.equal(request.Enabled, false)
  assert.deepEqual(request.DisposalConfig.replaced_old_disposal, { recycle_dir: { path: '', retention_days: 30 } })
})

test('CD2 route detection respects path boundaries and unavailable mapping data', () => {
  assert.equal(archiveRoute('/mnt/cd2/films', ['/mnt/cd2/']), 'CloudDrive2')
  assert.equal(archiveRoute('/mnt/cd20', ['/mnt/cd2']), '本地盘')
  assert.equal(archiveRoute('/mnt/cd2', ['/mnt/cd2']), 'CloudDrive2')
  assert.equal(archiveRoute('/mnt/cd2', null), '路由未知')
})

test('missing evidence stays Unknown and cannot be confused with a confirmed absence', () => {
  assert.equal(evidenceText('absent'), '无')
  assert.equal(evidenceText('unknown'), 'Unknown')
  assert.equal(evidenceText(undefined), 'Unknown')
  assert.equal(evidenceText({ known: 'DV' }), 'DV')
  assert.equal(diffEvidence('unknown', 'unknown'), 'unknown')
  assert.equal(diffEvidence(undefined, 'absent'), 'unknown')
  assert.equal(diffEvidence({ known: 'DV' }, 'absent'), 'changed')
  assert.equal(diffEvidence({ known: 'DV' }, { known: 'DV' }), 'same')
  assert.equal(scoreDelta(null, 5), null)
  assert.equal(scoreDelta(0, 5), 5)
  assert.equal(scoreDelta(5, 0), -5)
})

test('diagnostics retain location, offending pattern, kind and server message', () => {
  const text = formatDiagnostic({ kind: 'unsupported_regex', location: 'group.3', source: '(?<=X)Y', message: 'lookbehind' })
  for (const part of ['不支持的正则', 'group.3', '(?<=X)Y', 'lookbehind']) assert.ok(text.includes(part))
})

test('SY conversion only permits reviewed warnings and never skips incompatible rules', () => {
  assert.equal(importAllowed([], false), true)
  assert.equal(importAllowed([{ kind: 'missing_section' }], false), false)
  assert.equal(importAllowed([{ kind: 'missing_section' }, { kind: 'hard_reject_suggested' }], true), true)
  for (const kind of ['unsupported_regex', 'unsupported_keyword', 'unsupported_score'] as const) {
    assert.equal(importAllowed([{ kind: 'hard_reject_suggested' }, { kind }], true), false)
  }
})

test('presets keep all dimensions, ordered fallback and independent drafts', () => {
  const base: ArchiveQualityProfileConfig = {
    edition_buckets: [{ name: 'IMAX', pattern: 'IMAX' }, { name: 'Best', pattern: null }],
    dimensions: Object.keys(dimensionLabels).map(name => ({ name, weight: 1, tiers: [{ pattern: '(?i)WEB-DL', score: 12 }] })),
    size_weight: 0.15, max_size_bonus: 1.5, hard_reject_tags: [],
  }
  const remux = profilePreset(base, 'remux')
  const web = profilePreset(base, 'web')
  assert.equal(web.dimensions.length, 11)
  const sourceWeight = (config: ArchiveQualityProfileConfig) => config.dimensions.find(d => d.name === 'resource_type')!.weight
  assert.ok(sourceWeight(remux) > sourceWeight(web))
  assert.equal(sourceWeight(base), 1)
  assert.deepEqual(singleBucket(remux.edition_buckets), [{ name: 'Best', pattern: null }])
  assert.equal(remux.edition_buckets.length, 2)
  assert.throws(() => singleBucket([]), /兜底/)
})

test('status catalog covers all job states and raw reasons stay visible', () => {
  assert.equal(Object.keys(jobStatuses).length, 11)
  assert.equal(jobStatuses.needs_confirmation.tone, 'warning')
  assert.equal(jobStatuses.failed_needs_review.tone, 'danger')
  assert.equal(jobStatuses.completed.tone, 'success')
  assert.equal(decisionLabel('unidentified'), '低置信度')
  assert.equal(decisionLabel('missing_video'), '缺失视频信息')
  assert.equal(decisionLabel('disc_package'), '原盘')
  assert.equal(decisionLabel('abandon'), '忽略放弃')
  assert.equal(decisionLabel('future'), 'future')
})

test('review target initialization and selection guard against stale or missing incumbents', () => {
  const two = [{ version_id: 10 }, { version_id: 20 }]
  const one = [{ version_id: 10 }]

  // Empty incumbents preserve a valid saved TargetVersionId and allow manual entry.
  assert.equal(initialReviewTarget(71, []), 71)
  assert.equal(initialReviewTarget(null, []), undefined)
  assert.equal(initialReviewTarget(0, []), undefined)
  assert.equal(resolveSelectedReviewTarget([], undefined, '71'), 71)
  assert.equal(resolveSelectedReviewTarget([], undefined, ' 42 '), 42)
  assert.equal(resolveSelectedReviewTarget([], undefined, '0'), undefined)
  assert.equal(resolveSelectedReviewTarget([], undefined, 'abc'), undefined)

  // Non-empty incumbents only accept TargetVersionId when present; otherwise default to sole incumbent.
  assert.equal(initialReviewTarget(20, two), 20)
  assert.equal(initialReviewTarget(99, two), undefined)
  assert.equal(initialReviewTarget(null, two), undefined)
  assert.equal(initialReviewTarget(99, one), 10)
  assert.equal(initialReviewTarget(null, one), 10)

  // Selection with non-empty incumbents rejects stale target IDs.
  assert.equal(resolveSelectedReviewTarget(two, 20, '99'), 20)
  assert.equal(resolveSelectedReviewTarget(two, 99, '20'), undefined)
  assert.equal(resolveSelectedReviewTarget(two, undefined, '20'), undefined)
})

test('revealing an invalid control inside nested closed details opens all ancestor details', () => {
  const form: DetailsLikeElement = { tagName: 'FORM', parentElement: null }
  const outer: DetailsLikeElement = { tagName: 'DETAILS', open: false, parentElement: form }
  const wrapper: DetailsLikeElement = { tagName: 'DIV', parentElement: outer }
  const inner: DetailsLikeElement = { tagName: 'DETAILS', open: false, parentElement: wrapper }
  const input: InvalidFormControlElement = {
    tagName: 'INPUT',
    parentElement: inner,
    getAttribute: name => (name === 'aria-label' ? '档位正则' : null),
  }

  const result = revealInvalidFormControl(input as unknown as EventTarget, form)
  assert.equal(result.control, input)
  assert.equal(result.openedDetails, 2)
  assert.equal(result.label, '档位正则')
  assert.equal(outer.open, true)
  assert.equal(inner.open, true)
  assert.ok(invalidFormMessage(result.label, result.openedDetails).includes('已自动展开折叠项'))
  assert.ok(invalidFormMessage(result.label, result.openedDetails).includes('档位正则'))
  assert.ok(invalidFormMessage('', 0).includes('标红或必填字段'))
})

for (const status of ['needs_confirmation', 'failed_needs_review'] as const) {
  test(`${status} allows all resolutions before commit with an attached task`, () => {
    const job = { Status: status, TaskId: 'task', CommittedContentRevision: null }
    assert.deepEqual(allowedResolveActions(job), ['wash_replace', 'keep_multi_version', 'discard_source', 'retry', 'abandon'])
    assert.equal(canReviewJob(job), true)
  })

  test(`${status} stays reviewable only for abandon after commit or task removal`, () => {
    for (const job of [
      { Status: status, TaskId: 'task', CommittedContentRevision: 42 },
      { Status: status, TaskId: null, CommittedContentRevision: null },
      { Status: status, TaskId: null, CommittedContentRevision: 42 },
    ]) {
      assert.deepEqual(allowedResolveActions(job), ['abandon'])
      assert.equal(canReviewJob(job), true)
    }
  })
}

test('terminal and in-progress jobs never allow review, even after commit or task removal', () => {
  for (const status of [
    'completed', 'skipped', 'observing', 'queued', 'evaluating', 'deferred_in_use', 'moving', 'disposing_old', 'rejecting_source',
  ] as const) {
    for (const job of [
      { Status: status, TaskId: 'task', CommittedContentRevision: null },
      { Status: status, TaskId: null, CommittedContentRevision: 42 },
    ]) {
      assert.deepEqual(allowedResolveActions(job), [], status)
      assert.equal(canReviewJob(job), false, status)
    }
  }
})

test('resolve requires exactly one replacement and preserves season zero and full spans', () => {
  const draft = { media: 'Episode' as const, season: '0', start: '3', end: '5', ids: { Tmdb: '42' } }
  assert.deepEqual(buildResolution('wash_replace', draft, 71), {
    Action: 'wash_replace', TargetVersionId: 71, ProviderIds: { Tmdb: '42' },
    MediaType: 'Episode', SeasonNumber: 0, EpisodeStart: 3, EpisodeEnd: 5,
  })
  assert.throws(() => buildResolution('wash_replace', draft), /版本/)
  for (const change of [{ end: '2' }, { end: '20' }, { season: '' }, { start: '0.5' }]) {
    assert.throws(() => buildResolution('retry', { ...draft, ...change }), /集/)
  }
  assert.deepEqual(buildResolution('discard_source', draft, 71), { Action: 'discard_source' })
  assert.deepEqual(buildResolution('abandon', draft, 71), { Action: 'abandon' })
  assert.deepEqual(buildResolution('keep_multi_version', { ...draft, media: 'Movie' }, 71),
    { Action: 'keep_multi_version', MediaType: 'Movie', ProviderIds: { Tmdb: '42' } })
})

test('filename preview applies rewrites in order and uses the first matching category', () => {
  const fallback = { name: '其他', genre_ids: [], original_language: [], origin_country: [], fallback: true }
  const preview = filenamePreview('Show {tmdb-1}/Old.2024.S01E04-E05.IMAX.2160p.WEB-DL-FD.mkv', {
    custom_release_groups: ['FD'],
    categories: { movie: [fallback], tv: [{ ...fallback, name: '动漫', fallback: false, genre_ids: [16] }, fallback] },
    rewrite_rules: [
      { filename_replace: { pattern: { regex: '^Old' }, replacement: 'Show' } },
      { season_episode_offset: { match_title_or_pattern: { literal: 'Show' }, from_season: 1, target_season: 0,
        episode_offset: -2, episode_range: [3, 6], target_provider_id: 'tmdb-42' } },
    ],
  }, { genres: [16], language: '', countries: [] })
  assert.equal(preview.context.Title, 'Show')
  assert.equal(preview.context.TmdbId, '42')
  assert.equal(preview.context.Year, 2024)
  assert.equal(preview.context.ReleaseGroup, 'FD')
  assert.equal(preview.context.Edition, 'IMAX')
  assert.equal(preview.context.Category, '动漫')
  assert.deepEqual(preview.context.Episode, { Season: 0, Start: 2, End: 3 })
})

test('both notification channels allow archive events without subscribing by default', () => {
  assert.deepEqual(ARCHIVE_EVENTS, { 'archive.washed': '洗版升级', 'archive.needs_confirmation': '归档待确认' })
  const eventIds = Object.keys(ARCHIVE_EVENTS)
  for (const form of [{ ...emptyEditor(), url: 'https://example.org' },
    { ...emptyTelegramEditor(), botToken: '123456789:ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijk', chatId: '123456' }]) {
    assert.ok(eventIds.every(id => !form.eventIds.includes(id)))
    assert.deepEqual(buildNotificationPayload({ ...form, eventIds }).payload?.EventIds, eventIds)
  }
})

test('jobs client uses PascalCase filters, explicit include_failed, and void resolve', async () => {
  const original = globalThis.fetch
  const calls: string[] = []
  try {
    globalThis.fetch = async (path, init) => {
      calls.push([init?.method, path, init?.body].filter(Boolean).join(' '))
      return init?.method === 'POST' ? new Response(null, { status: 204 }) : Response.json({ DeletedCount: 2 })
    }
    await api.archive.jobs({ Status: 'needs_confirmation', Limit: 1, Offset: 0 })
    await api.archive.clearJobs(false)
    assert.equal((await api.archive.clearJobs(true)).DeletedCount, 2)
    await api.archive.resolve('abc', { Action: 'retry' })
    assert.deepEqual(calls, [
      'GET /Linlang/Archive/Jobs?Status=needs_confirmation&Limit=1&Offset=0',
      'DELETE /Linlang/Archive/Jobs?include_failed=false',
      'DELETE /Linlang/Archive/Jobs?include_failed=true',
      'POST /Linlang/Archive/Jobs/abc/Resolve {"Action":"retry"}',
    ])
  } finally {
    globalThis.fetch = original
  }
})

test('filename preview handles custom groups, directory ID inheritance and filename precedence', () => {
  const rules = { custom_release_groups: ['Group-X'], categories: { movie: [], tv: [] }, rewrite_rules: [] }
  const sample = { genres: [], countries: [], language: '' }
  const result = filenamePreview('Folder-PARENT {tmdb-10}/[Group-X] Film.2001.{tmdb-42}.mkv', rules, sample)
  assert.equal(result.context.ReleaseGroup, 'Group-X')
  assert.equal(result.context.Title, 'Film')
  assert.equal(result.context.TmdbId, '42')
  const plain = filenamePreview('Parent-FD {tvdb-12}/Show.S00E01.mkv', rules, sample)
  assert.equal(plain.ids.tvdb, '12')
  assert.equal(plain.context.ReleaseGroup, undefined)
  assert.equal(plain.context.Episode?.Season, 0)
  assert.throws(() => filenamePreview('Film.{tmdb-1}.{tmdb-2}.mkv', rules, sample), /冲突/)
})

test('offset rules cannot silently split a multi-episode sample', () => {
  assert.throws(() => filenamePreview('Show.S01E01-E03.mkv', {
    custom_release_groups: [], categories: { movie: [], tv: [] },
    rewrite_rules: [{ season_episode_offset: {
      match_title_or_pattern: { literal: 'Show' }, from_season: 1, episode_range: [2, 4],
      target_provider_id: null, target_season: 2, episode_offset: 0,
    } }],
  }, { genres: [], language: '', countries: [] }), /部分集号/)
})

test('archive client preserves raw import strings, write-only secrets and dry run body shape', async () => {
  const original = globalThis.fetch
  const calls: Array<[string, string, unknown]> = []
  const task = newTask()
  const symedia = { MetaWeight: '{"a":1,"a":2}', CategoryYaml: 'movie:\n', CustomKeywords: 'a => b' }
  try {
    globalThis.fetch = async (path, init) => {
      const body = init?.body === undefined ? undefined : JSON.parse(String(init.body))
      calls.push([String(init?.method), String(path), body])
      if (init?.method === 'DELETE') return new Response(null, { status: 204 })
      return Response.json({ DiscoveredCount: 3 }, { status: 202 })
    }
    await api.archive.tasks.create({ ...task, WebhookSecret: 'new' })
    await api.archive.tasks.update('task', { ...task, WebhookSecret: '' })
    await api.archive.tasks.get('task')
    await api.archive.dryRun('task', { Limit: 5, Paths: ['show.mkv'] })
    assert.equal((await api.archive.run('task')).DiscoveredCount, 3)
    await api.archive.importSymedia(symedia)
    await api.archive.qualityProfiles.list()
    await api.archive.namingRules.remove('rule')
    assert.deepEqual(calls, [
      ['POST', '/Linlang/Archive/Tasks', { ...task, WebhookSecret: 'new' }],
      ['PUT', '/Linlang/Archive/Tasks/task', { ...task, WebhookSecret: '' }],
      ['GET', '/Linlang/Archive/Tasks/task', undefined],
      ['POST', '/Linlang/Archive/Tasks/task/DryRun', { Limit: 5, Paths: ['show.mkv'] }],
      ['POST', '/Linlang/Archive/Tasks/task/Run', undefined],
      ['POST', '/Linlang/Archive/ImportSymedia', symedia],
      ['GET', '/Linlang/Archive/QualityProfiles', undefined],
      ['DELETE', '/Linlang/Archive/NamingRules/rule', undefined],
    ])
  } finally {
    globalThis.fetch = original
  }
})
