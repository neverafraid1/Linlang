// Run npm ci, then npx playwright-core install chromium (or set CHROMIUM_PATH
// to an existing executable) and npm run test:browser. No live server is used.
import assert from 'node:assert/strict'
import test, { after, before } from 'node:test'
import { chromium } from 'playwright-core'
import { build } from 'vite'

const origin = 'https://linlang.invalid'
const assets = new Map()
let browser

before(async () => {
  const { output } = await build({ logLevel: 'error', build: { write: false } })
  const types = { html: 'text/html', js: 'text/javascript', css: 'text/css', svg: 'image/svg+xml' }
  for (const file of output) {
    const contentType = types[file.fileName.split('.').at(-1)]
    assets.set('/web/' + file.fileName, { contentType, body: file.code ?? file.source })
  }
  browser = await chromium.launch({ executablePath: process.env.CHROMIUM_PATH })
})
after(async () => browser?.close())

async function openPage(t, path, respond, socket = () => {}, virtualTime = false) {
  const context = await browser.newContext({ serviceWorkers: 'block' })
  const page = await context.newPage()
  page.setDefaultTimeout(5000)
  if (virtualTime) await page.clock.install({ time: new Date('2026-06-05T12:00:00Z') })
  const errors = []
  t.after(async () => {
    await context.close()
    assert.deepEqual(errors, [])
  })
  page.on('pageerror', error => errors.push(error.message))
  await page.addInitScript(() => {
    if (location.pathname === '/web/') return
    localStorage.setItem('linlang-auth', JSON.stringify({
      token: 'browser-test',
      userId: 'admin',
      serverId: 'server',
      epoch: '1',
    }))
  })
  await page.routeWebSocket('**/*', socket)
  await page.route('**/*', async route => {
    const req = route.request()
    const url = new URL(req.url())
    const key = req.method() + ' ' + url.pathname
    if (url.origin === origin) {
      if (url.pathname === path.split('?')[0]) return route.fulfill(assets.get('/web/index.html'))
      if (assets.has(url.pathname)) return route.fulfill(assets.get(url.pathname))
      if (key === 'GET /System/Info') return route.fulfill({ json: { Version: 'test' } })
      if (key === 'GET /Users/admin') {
        return route.fulfill({ json: { Id: 'admin', Name: 'Admin', Policy: { IsAdministrator: true } } })
      }
      const reply = await respond(key, url, req)
      if (reply) return route.fulfill(reply)
    }
    errors.push('Unexpected request: ' + key)
    return route.abort()
  })
  await page.goto(origin + path)
  return page
}

const sections = {
  '/Users/admin/Views': '媒体库',
  '/Users/admin/Items/Resume': '继续观看',
  '/Shows/NextUp': '下一集',
  '/Users/admin/Items/Latest': '最新添加',
  Movie: '电影',
  Series: '剧集',
}

for (const failed of Object.values(sections)) {
  test('首页单栏失败与恢复 / ' + failed, async t => {
    const calls = []
    const page = await openPage(t, '/web/home', (key, url) => {
      const id = url.pathname === '/Items' ? url.searchParams.get('IncludeItemTypes') : url.pathname
      const name = sections[id]
      if (!name || !key.startsWith('GET ')) return
      const fail = name === failed && !calls.includes(name)
      calls.push(name)
      if (fail) return { status: 503, json: { Message: '暂不可用' } }
      const Items = [{ Id: id, Name: name + '样例', Type: 'Movie' }]
      return { json: id.endsWith('/Latest') ? Items : { Items, TotalRecordCount: 1 } }
    })
    const warning = page.getByText('部分栏目加载失败：' + failed, { exact: true })
    await warning.waitFor()
    const labels = Object.values(sections)
    assert.deepEqual(calls.slice().sort(), labels.slice().sort())
    for (const name of labels) {
      const section = page.locator('section').filter({ has: page.getByRole('heading', { name, exact: true }) })
      assert.equal(await section.getByRole('button', { name: new RegExp(name + '样例') }).count(), name === failed ? 0 : 1)
    }
    await page.getByRole('button', { name: '刷新', exact: true }).click()
    await warning.waitFor({ state: 'hidden' })
    await page.getByRole('heading', { name: failed, exact: true }).waitFor()
    assert.equal(calls.filter(name => name === failed).length, 2)
  })
}

test('首页全部请求失败时提示重试并保留上次可用内容', async t => {
  let offline = true
  const page = await openPage(t, '/web/home', (key, url) => {
    if (!key.startsWith('GET ') || !(url.pathname in sections || url.pathname === '/Items')) return
    // No body is also a failed read for a collection, unlike a valid empty array.
    if (offline && url.pathname.endsWith('/Latest')) return { status: 204 }
    if (offline) return { status: 503, json: { Message: '暂不可用' } }
    if (url.pathname.endsWith('/Latest')) return { json: [] }
    const Items = url.pathname.endsWith('/Views') ? [{ Id: '1', Name: '可用媒体库' }] : []
    return { json: { Items, TotalRecordCount: Items.length } }
  })
  const outage = page.getByText('首页加载失败，请刷新重试')
  const refresh = page.getByRole('button', { name: '刷新', exact: true })
  await outage.waitFor()
  assert.equal(await page.getByText('媒体库为空').count(), 0)
  offline = false
  await refresh.click()
  await page.getByText('可用媒体库').waitFor()
  offline = true
  await refresh.click()
  await outage.waitFor()
  assert.ok(await page.getByText('可用媒体库').isVisible())
})

// Different dimensions let the test verify that the new pixels decoded in
// both the original preview and its thumbnail, not just that the URL changed.
const beforePng = Buffer.from('iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR4AWK6o6b2HwAAAP//UspkBQAAAAZJREFUAwAFPAIqRUAs/AAAAABJRU5ErkJggg==', 'base64')
const afterPng = Buffer.from('iVBORw0KGgoAAAANSUhEUgAAAAIAAAACCAYAAABytg0kAAAAEklEQVR4AWJSTX79H4SZGKAAAAAA//+CvkoFAAAABklEQVQDAD84BOmJ6KhpAAAAAElFTkSuQmCC', 'base64')

async function openEditor(t) {
  const film = { Id: '42', Name: '待编辑', Type: 'Movie', ImageTags: { Primary: 'old' }, ProviderIds: {} }
  const other = { ...film, Id: '43', Name: '保留原图' }
  const saves = [], uploads = [], images = []
  const page = await openPage(t, '/web/metadata', (key, url, req) => {
    switch (key) {
      case 'GET /Library/VirtualFolders/Query': return { json: { Items: [] } }
      case 'GET /Linlang/Metadata/Issues':
        return { json: { Items: [film, other], TotalRecordCount: 2, PendingQueueCount: 0, FailedCount: 0, NoMatchCount: 0 } }
      case 'GET /Users/admin/Items/42': return { json: film }
      case 'GET /Items/42/Images': return { json: [{ ImageType: 'Primary' }, { ImageType: 'Backdrop', ImageIndex: 0 }] }
      case 'POST /Items/42':
        saves.push(req.postDataJSON())
        if (saves.length === 1) return { status: 503, json: { Message: '保存暂不可用' } }
        Object.assign(film, saves.at(-1))
        return { status: 204 }
      case 'POST /Items/42/Images/Primary':
        uploads.push(req.postDataBuffer())
        film.ImageTags = { Primary: 'new' }
        return { status: 204 }
      case 'GET /Items/42/Images/Primary':
      case 'GET /Items/42/Images/Primary/0':
      case 'GET /Items/43/Images/Primary':
        images.push(url.pathname)
        return { contentType: 'image/png', body: uploads.length && url.pathname.startsWith('/Items/42/') ? afterPng : beforePng }
    }
  })
  await page.getByText(film.Name, { exact: true }).click()
  const dialog = page.getByRole('dialog')
  await dialog.getByRole('tab', { name: '元数据' }).waitFor()
  return { page, dialog, saves, uploads, images }
}

test('保存失败保留输入，重试只提交已改字段', async t => {
  const { page, dialog, saves } = await openEditor(t)
  const title = dialog.locator('label:text-is("标题") + input')
  const overview = dialog.locator('label:text-is("简介") + textarea')
  const save = dialog.getByRole('button', { name: '保存', exact: true })
  const draft = { Name: '修正标题', Overview: '第一行\n第二行' }
  await title.fill(draft.Name)
  await overview.fill(draft.Overview)
  await save.click()
  await dialog.getByText('保存暂不可用').waitFor()
  assert.deepEqual(saves, [draft])
  assert.equal(await title.inputValue(), draft.Name)
  assert.equal(await overview.inputValue(), draft.Overview)
  await save.click()
  await page.locator('tbody').getByText(draft.Name, { exact: true }).waitFor()
  assert.deepEqual(saves, [draft, draft])
  assert.equal(await save.isDisabled(), true)
})

test('替换海报只重新请求该条目的主图预览和缩略图', async t => {
  const { page, dialog, uploads, images } = await openEditor(t)
  await dialog.getByRole('tab', { name: '图片' }).click()
  const waitForPosters = width => page.waitForFunction(expected => {
    const posters = [...document.querySelectorAll('img[src^="/Items/"]')]
    return posters.length === 3 && posters.every(img => img.complete &&
      img.naturalWidth === (img.src.includes('/42/') ? expected : 1))
  }, width)
  await waitForPosters(1)
  const target = ['/Items/42/Images/Primary', '/Items/42/Images/Primary/0']
  assert.deepEqual(images.splice(0).sort(), [...target, '/Items/43/Images/Primary'])
  await dialog.locator('input[type=file]').setInputFiles({ name: 'poster.png', mimeType: 'image/png', buffer: afterPng })
  await waitForPosters(2)
  assert.deepEqual(uploads, [afterPng])
  assert.deepEqual(images.sort(), target)
  assert.equal(await page.locator('tbody img[src*="/42/"]').evaluate(img => new URL(img.src).searchParams.get('tag')), 'new')
})

function libraryRequest(key, options = {}) {
  if (key === 'GET /Library/VirtualFolders/Query') {
    return { json: { Items: [{ Id: '12', Name: '电影库', Locations: ['/movies'], CollectionType: 'movies', LibraryOptions: options }] } }
  }
  if (['GET /Linlang/Import/Emby', 'GET /Localization/Options', 'GET /Localization/Countries'].includes(key)) {
    return { json: [] }
  }
}

test('editing a monitor leaves providers inherited and rejects a stale deletion policy', async t => {
  const options = { EnableRealtimeMonitor: true, LinlangAllowMassDelete: false, LinlangMountSentinelFile: 'ready', TypeOptions: [] }
  const saves = []
  const page = await openPage(t, '/web/libraries', (key, url, req) => {
    if (key === 'GET /Libraries/AvailableOptions') {
      return { json: { DefaultLibraryOptions: { TypeOptions: [{ Type: 'Movie', MetadataFetchers: ['TheMovieDb'] }] } } }
    }
    if (key === 'POST /Library/VirtualFolders/LibraryOptions') {
      saves.push(req.postDataJSON().LibraryOptions)
      options.EnableRealtimeMonitor = false
      return { status: 204 }
    }
    return libraryRequest(key, options)
  })
  const open = page.getByRole('button', { name: '设置', exact: true })
  const dialog = page.getByRole('dialog')
  const save = dialog.getByRole('button', { name: '保存', exact: true })
  await open.click()
  await dialog.getByRole('switch').first().click()
  await save.click()
  await dialog.waitFor({ state: 'hidden' })
  assert.deepEqual(saves, [{ EnableRealtimeMonitor: false, LinlangAllowMassDelete: false, LinlangMountSentinelFile: 'ready' }])
  await open.click()
  await dialog.getByRole('switch').first().click()
  options.LinlangMountSentinelFile = 'changed'
  await save.click()
  await page.getByText('媒体库设置已更新，请重新打开设置后再保存').waitFor()
  assert.equal(saves.length, 1)
})

function coverConfig() {
  return {
    DefaultTemplate: 'diagonal_collage', DefaultFont: 'smiley_sans', DefaultEnglishFont: 'montserrat_bold',
    DefaultFontScale: 'standard', DefaultSelectionMode: 'top_rated', DefaultColorMode: 'auto_palette',
    DefaultBgColor: '#182235', DefaultOutputFormat: 'jpeg', RespectManualCovers: true,
    ExcludedTargetKeys: [], Fonts: [], Targets: [{
      TargetKey: 'library:12', Kind: 'library', Id: '12', Name: '电影库',
      DefaultAspectRatio: 'landscape_16x9', DefaultSubtitle: 'MOVIES',
      Config: { Subtitle: 'old', PinnedItemIds: [], ExcludedItemIds: [], Excluded: false },
    }],
  }
}

test('a persisted cover triggers a refresh before generation fails, with explicit subtitle clearing', async t => {
  const config = coverConfig()
  const payloads = []
  const page = await openPage(t, '/web/libraries', (key, url, req) => {
    if (key === 'GET /Linlang/CoverGenerator/Config') return { json: config }
    if (key === 'POST /Linlang/CoverGenerator/Preview') return { contentType: 'image/png', body: beforePng }
    if (key === 'POST /Linlang/CoverGenerator/Config') {
      payloads.push(['save', req.postDataJSON().Targets['library:12'].Subtitle])
      return { json: config }
    }
    if (key === 'POST /Linlang/CoverGenerator/Generate') {
      const { Subtitle, SaveConfig } = req.postDataJSON()
      payloads.push(['generate', Subtitle, SaveConfig])
      return { status: 500, json: { message: '渲染中断' } }
    }
    return libraryRequest(key)
  })
  await page.getByRole('button', { name: '生成封面', exact: true }).click()
  const dialog = page.getByRole('dialog')
  await dialog.getByPlaceholder('电影库').fill('Custom')
  await dialog.getByPlaceholder('MOVIES').fill('')
  // Concurrent requests may reach separate Playwright routes out of order.
  // Observe dispatch in the page and verify the actual payloads at the routes.
  const dispatches = await page.evaluateHandle(() => {
    const paths = []
    const send = window.fetch.bind(window)
    window.fetch = (path, init) => {
      if (['/Linlang/CoverGenerator/Config', '/Library/VirtualFolders/Query', '/Linlang/CoverGenerator/Generate'].includes(path)) {
        paths.push(path)
      }
      return send(path, init)
    }
    return paths
  })
  const refresh = page.waitForResponse(res => res.url().endsWith('/Library/VirtualFolders/Query'))
  await dialog.getByRole('button', { name: '生成并应用封面' }).click()
  await dialog.getByText('配置已保存，封面生成失败：渲染中断').waitFor()
  await refresh
  assert.deepEqual(await dispatches.jsonValue(), [
    '/Linlang/CoverGenerator/Config', '/Library/VirtualFolders/Query', '/Linlang/CoverGenerator/Generate',
  ])
  assert.deepEqual(payloads, [['save', null], ['generate', '', false]])
})

test('a restore reconciles configuration after leaving the backup tab', async t => {
  let restoring = false
  let complete
  let reads = 0
  const finished = new Promise(resolve => { complete = resolve })
  const status = { Operation: 'restore', Running: true, StartedAt: '2026-01-01T13:00:00Z', BackupName: 'test.gz' }
  const page = await openPage(t, '/web/settings', async key => {
    if (key === 'GET /System/Configuration') return { json: { ServerName: ++reads === 1 ? 'before' : 'after' } }
    if (key === 'GET /Linlang/MetadataProviders') return { json: {} }
    if (key === 'POST /Linlang/Backups/test.gz/Restore') {
      restoring = true
      return { status: 202, json: status }
    }
    if (key === 'GET /Linlang/Backups') {
      if (restoring) await finished
      return { json: { Status: { Running: false, Operation: null }, Backups: [{ Name: 'test.gz', Size: 10 }] } }
    }
    return libraryRequest(key)
  })
  await page.locator('input[value="before"]').fill('unsubmitted')
  await page.getByRole('button', { name: '备份与恢复' }).click()
  await page.getByRole('button', { name: '恢复', exact: true }).click()
  await page.getByRole('button', { name: '开始恢复' }).click()
  await page.getByText('已开始恢复，完成后将自动重启').waitFor()
  await page.getByRole('button', { name: '常规', exact: true }).click()
  complete()
  await page.locator('input[value="after"]').waitFor()
  assert.equal(reads, 2)
  assert.equal(await page.getByRole('button', { name: '保存更改' }).isDisabled(), true)
})

test('logs probe the directory on disconnect and replace the tail on reconnect and UTC rollover', async t => {
  const sockets = []
  const name = 'linlangserver.log.2026-06-05'
  let day = '05'
  let disk = ['A', 'B', 'B']
  let probes = 0
  const limits = []
  const page = await openPage(t, '/web/logs', (key, url) => {
    if (key === 'GET /System/Logs/Query') {
      probes++
      return {
        headers: { date: new Date('2026-06-' + day + 'T12:00:00Z').toUTCString() },
        json: { Items: [{ Name: name, Size: 30 }], TotalRecordCount: 1 },
      }
    }
    if (key === 'GET /System/Logs/' + name + '/Lines') {
      assert.equal(url.searchParams.get('Tail'), 'true')
      assert.equal(url.searchParams.get('StartIndex'), null)
      limits.push(Number(url.searchParams.get('Limit')))
      return { json: { Items: disk, TotalRecordCount: disk.length } }
    }
  }, ws => sockets.push(ws))
  await page.getByText('实时连接').waitFor()
  await page.getByText('B', { exact: true }).nth(1).waitFor()
  assert.equal(sockets.length, 1)
  await sockets[0].close({ code: 1008, reason: 'denied' })
  await page.getByText('连接已暂停').waitFor()
  assert.equal(probes, 2)
  disk = ['reconnected']
  await page.getByRole('button', { name: '重试' }).click()
  await page.getByText('实时连接').waitFor()
  await page.getByText('reconnected', { exact: true }).waitFor()
  assert.equal(await page.getByText('B', { exact: true }).count(), 0)
  assert.equal(sockets.length, 2)
  day = '06'
  disk = ['historical']
  await page.getByTitle('刷新', { exact: true }).click()
  await page.getByText('历史日志').waitFor()
  await page.getByText('historical', { exact: true }).waitFor()
  assert.ok(limits.length >= 3 && limits.every(limit => limit > 0))
})

test('a partial metadata batch refreshes successful writes and retries only the throttled ID', async t => {
  const ids = ['42', '43']
  let reads = 0
  const writes = []
  const page = await openPage(t, '/web/metadata', (key, url) => {
    if (key === 'GET /Linlang/Metadata/Issues') {
      reads++
      const Items = ids.map(Id => ({ Id, Name: '电影' + Id, Type: 'Movie', ProviderIds: {}, LockData: writes.includes(Id) }))
      return { json: { Items, TotalRecordCount: 2, PendingQueueCount: 0, FailedCount: 0, NoMatchCount: 0 } }
    }
    if (key.startsWith('POST /Items/')) {
      const id = url.pathname.split('/').at(-1)
      writes.push(id)
      if (id === '43' && writes.filter(value => value === '43').length === 1) return { status: 429 }
      return { status: 204 }
    }
    return libraryRequest(key)
  })
  await page.locator('thead input[type=checkbox]').check()
  await page.getByRole('button', { name: '锁定', exact: true }).click()
  await page.getByText('已更新 1 项锁定状态。失败编号：43').waitFor()
  const refreshed = page.waitForResponse(response => response.url().includes('/Linlang/Metadata/Issues'))
  await page.getByRole('button', { name: '重试暂时失败项' }).click()
  await refreshed
  await page.getByText('已更新 1 项锁定状态', { exact: true }).waitFor()
  assert.equal(reads, 3)
  assert.deepEqual(writes.sort(), ['42', '43', '43'])
})

test('key 301 is accessible and a permission failure clears all key actions without logout', async t => {
  const keys = Array.from({ length: 301 }, (_, i) => ({ Id: i + 1, AppName: 'app-' + (i + 1), AccessToken: 'token-' + i }))
  const pages = []
  let path
  const page = await openPage(t, '/web/apikeys', (key, url) => {
    if (key === 'GET /Auth/Keys') {
      const start = Number(url.searchParams.get('StartIndex'))
      const limit = Number(url.searchParams.get('Limit'))
      pages.push(start)
      return { json: { Items: keys.slice(start, start + limit), TotalRecordCount: keys.length } }
    }
    if (key.startsWith('DELETE /Auth/Keys/')) {
      path = url.pathname
      return { status: 403, json: { message: 'Admin access required' } }
    }
  })
  const row = page.locator('tbody tr').first()
  await row.getByText('app-301').waitFor()
  assert.deepEqual(pages, [0, 200])
  await row.getByTitle('撤销').click()
  await page.getByRole('dialog').getByRole('button', { name: '撤销', exact: true }).click()
  await page.getByText('权限已变化，请重新验证后再访问密钥').waitFor()
  assert.equal(await page.getByTitle('复制').count(), 0)
  assert.equal(await page.evaluate(() => JSON.parse(localStorage.getItem('linlang-auth')).token), 'browser-test')
  assert.equal(path, '/Auth/Keys/301')
})

test('sparse enhancement save excludes all untouched global fields', async t => {
  const global = { MediaInfoConcurrency: 2, MetadataScrapeConcurrency: 3, MarkerDetectionConcurrency: 1, EnableEpisodeCatchUp: true }
  const writes = []
  const page = await openPage(t, '/web/enhancements', (key, url, req) => {
    if (key === 'POST /Linlang/Enhancements') writes.push(req.postDataJSON())
    if (url.pathname === '/Linlang/Enhancements') return { json: { Global: global, Libraries: [] } }
  })
  await page.getByLabel('媒体探测并发数').fill('4')
  await page.getByRole('button', { name: '保存更改' }).click()
  await page.getByText('媒体增强配置已保存').waitFor()
  assert.deepEqual(writes, [{ Global: { MediaInfoConcurrency: 4 } }])
})

test('invalid detail and parent links cannot send a media request', async t => {
  const page = await openPage(t, '/web/media?item=..&parent=1%1F2', () => undefined)
  await page.getByText('媒体编号无效或导航层级过深').waitFor()
  assert.equal(await page.locator('meta[name=referrer]').getAttribute('content'), 'no-referrer')
})

test('changing the account in another tab discards the old editor and identity', async t => {
  const page = await openPage(t, '/web/apikeys', key => {
    if (key === 'GET /Auth/Keys') {
      return { json: { Items: [{ Id: 1, AppName: 'private-app', AccessToken: 'sensitive' }], TotalRecordCount: 1 } }
    }
    if (key === 'GET /web/') return { contentType: 'text/html', body: '<p>fresh document</p>' }
  })
  await page.getByText('private-app').waitFor()
  const other = await page.context().newPage()
  await other.route('**/*', route => route.fulfill({ contentType: 'text/html', body: '<p>second tab</p>' }))
  await other.goto(origin + '/other')
  await other.evaluate(() => {
    localStorage.setItem('linlang-auth', JSON.stringify({
      token: 'replacement',
      userId: 'second',
      serverId: 'server',
      epoch: '2',
    }))
  })
  await page.getByText('fresh document').waitFor()
  assert.equal(await page.getByText('private-app').count(), 0)
  assert.equal(await other.evaluate(() => JSON.parse(localStorage.getItem('linlang-auth')).token), 'replacement')
  await other.close()
})

test('a slash in the decoded task query is rejected before dispatch', async t => {
  const page = await openPage(t, '/web/tasks?task=scan%2F1', () => undefined)
  await page.getByText('任务编号无效').waitFor()
})

test('creation leaves episode provider defaults to the server', async t => {
  let created
  const page = await openPage(t, '/web/libraries', (key, url, req) => {
    if (key === 'POST /Library/VirtualFolders') {
      created = req.postDataJSON()
      return { status: 204 }
    }
    return libraryRequest(key)
  })
  await page.getByRole('button', { name: '新建媒体库', exact: true }).first().click()
  const dialog = page.getByRole('dialog')
  await dialog.getByRole('button', { name: '电视剧' }).click()
  await dialog.getByPlaceholder('剧集').fill('电视')
  await dialog.getByPlaceholder('/media/movies').fill('/tv')
  await dialog.getByRole('button', { name: '创建', exact: true }).click()
  await dialog.waitFor({ state: 'hidden' })
  assert.equal(created.CollectionType, 'tvshows')
  assert.equal('TypeOptions' in created.LibraryOptions, false)
})

test('409 reloads the library and requires a new review with a fresh path-free snapshot', async t => {
  const original = { EnableRealtimeMonitor: true, TypeOptions: [], LinlangAllowMassDelete: true, Extra: { a: 1 } }
  const updated = { ...original, LinlangAllowMassDelete: false, LinlangMountSentinelFile: '.mounted' }
  const posts = []
  let reads = 0
  const page = await openPage(t, '/web/libraries', (key, url, req) => {
    if (key === 'GET /Library/VirtualFolders/Query') {
      return libraryRequest(key, { ...(posts.length ? updated : original), PathInfos: [{ Path: '/movies' + ++reads }] })
    }
    if (key === 'GET /Libraries/AvailableOptions') {
      return { json: { DefaultLibraryOptions: { TypeOptions: [{ Type: 'Movie', MetadataFetchers: [] }] } } }
    }
    if (key === 'POST /Library/VirtualFolders/LibraryOptions') {
      posts.push(req.postDataJSON())
      return { status: posts.length === 1 ? 409 : 204 }
    }
    return libraryRequest(key)
  })
  const dialog = page.getByRole('dialog')
  const save = async () => {
    await page.getByRole('button', { name: '设置', exact: true }).click()
    await dialog.getByRole('switch').first().click()
    await dialog.getByRole('button', { name: '保存', exact: true }).click()
    await dialog.waitFor({ state: 'hidden' })
  }
  await save()
  await page.getByText(/媒体库设置冲突/).waitFor()
  await page.getByRole('button', { name: '设置', exact: true, disabled: false }).waitFor()
  assert.equal(reads, 3)
  assert.equal(posts.length, 1)
  assert.deepEqual(posts[0].ExpectedLibraryOptions, original)
  assert.equal('PathInfos' in posts[0].LibraryOptions, false)
  await save()
  assert.equal(posts.length, 2)
  assert.deepEqual(posts[1].ExpectedLibraryOptions, updated)
  assert.equal(posts[1].LibraryOptions.LinlangAllowMassDelete, false)
  assert.equal(posts[1].LibraryOptions.LinlangMountSentinelFile, '.mounted')
})

test('editing an episode limit preserves server providers, extra properties and unknown image rows', async t => {
  const episode = {
    Type: 'Episode', ImageFetchers: ['Image Capture', 'Server plugin'], Extra: 'keep',
    ImageOptions: [{ Type: 'StudioCustom', Extra: 7 }, { Type: 'primary', Limit: 1, MinWidth: 30, Extra: true }],
  }
  const options = { TypeOptions: [{ Type: 'StudioType', Extra: 1 }, episode] }
  let saved
  const page = await openPage(t, '/web/libraries', (key, url, req) => {
    if (key === 'POST /Library/VirtualFolders/LibraryOptions') {
      saved = req.postDataJSON().LibraryOptions
      return { status: 204 }
    }
    const response = libraryRequest(key, options)
    if (response?.json.Items) response.json.Items[0].CollectionType = 'tvshows'
    return response
  })
  await page.getByRole('button', { name: '设置', exact: true }).click()
  const dialog = page.getByRole('dialog')
  await dialog.getByText('图片下载', { exact: true }).click()
  for (const name of ['Image Capture', 'Server plugin']) {
    const box = dialog.getByRole('checkbox', { name }).last()
    await box.uncheck()
    await box.check()
  }
  await dialog.locator('input[max="10"]').last().fill('4')
  await dialog.getByRole('button', { name: '保存', exact: true }).click()
  await dialog.waitFor({ state: 'hidden' })
  assert.deepEqual(saved.TypeOptions, [options.TypeOptions[0], {
    ...episode, ImageFetcherOrder: episode.ImageFetchers,
    ImageOptions: [episode.ImageOptions[0], { ...episode.ImageOptions[1], Limit: 4 }],
  }])
})

function settingsRequest(key, name = 'initial') {
  if (key === 'GET /System/Configuration') return { json: { ServerName: name } }
  if (key === 'GET /Linlang/MetadataProviders') return { json: {} }
  return libraryRequest(key)
}

test('a backup can acquire a filename on completion and release the controls', async t => {
  const started = { Operation: 'backup', Running: true, StartedAt: '2026-10-01T00:00:00Z', BackupName: null }
  let submitted = false
  const page = await openPage(t, '/web/settings?section=backup', key => {
    if (key === 'POST /Linlang/Backups') {
      submitted = true
      return { status: 202, json: started }
    }
    if (key === 'GET /Linlang/Backups') {
      const Status = submitted
        ? { ...started, Running: false, BackupName: 'fresh.gz', Message: 'Backup completed' }
        : { Operation: null, Running: false, Message: 'ready' }
      return { json: { Status, Backups: [] } }
    }
    return settingsRequest(key)
  })
  await page.getByText('ready', { exact: true }).waitFor()
  const start = page.getByRole('button', { name: '创建备份', exact: true })
  await start.click()
  await page.getByText('Backup completed').waitFor()
  await start.waitFor()
  assert.equal(await start.isEnabled(), true)
  assert.equal(await page.getByText(/原操作状态未知/).count(), 0)
})

async function beginRestore(page) {
  await page.locator('input[value="initial"]').fill('keep draft')
  await page.getByRole('button', { name: '备份与恢复' }).click()
  await page.getByRole('button', { name: '恢复', exact: true }).click()
  await page.getByRole('button', { name: '开始恢复' }).click()
  await page.getByRole('button', { name: '常规', exact: true }).click()
  await page.locator('input[value="keep draft"]').waitFor()
}

test('a pending or malformed restore response blocks saves, then archive failure preserves the draft', async t => {
  const post = Promise.withResolvers()
  const reconciliation = Promise.withResolvers()
  let writes = 0
  const page = await openPage(t, '/web/settings', async key => {
    if (key === 'POST /Linlang/Backups/test.gz/Restore') {
      writes++
      return post.promise
    }
    if (key === 'GET /Linlang/Backups') {
      if (writes) {
        await reconciliation.promise
      }
      const Status = writes ? {
        Operation: 'restore', Running: false, BackupName: 'test.gz', StartedAt: '2026-10-01T00:00:00Z',
        Message: 'Backup operation failed: archive validation failed',
      } : { Operation: null, Running: false }
      return { json: { Status, Backups: [{ Name: 'test.gz', Size: 10 }] } }
    }
    return settingsRequest(key)
  })
  await beginRestore(page)
  const save = page.getByRole('button', { name: '保存更改' })
  assert.equal(await save.isDisabled(), true)
  const statusRead = page.waitForRequest(req => req.url().endsWith('/Linlang/Backups'))
  post.resolve({ status: 202, contentType: 'application/json', body: '{' })
  await statusRead
  assert.equal(await save.isDisabled(), true)
  reconciliation.resolve()
  await page.getByText(/恢复失败：Backup operation failed/).waitFor()
  assert.equal(await page.locator('input[value="keep draft"]').count(), 1)
  assert.equal(await save.isEnabled(), true)
  assert.equal(writes, 1)
})

test('a definitive rejection releases the restore guard without resetting the editor', async t => {
  const page = await openPage(t, '/web/settings', key => {
    if (key === 'POST /Linlang/Backups/test.gz/Restore') return { status: 400, json: { message: 'bad archive' } }
    if (key === 'GET /Linlang/Backups') {
      return { json: { Status: { Running: false, Operation: null }, Backups: [{ Name: 'test.gz', Size: 10 }] } }
    }
    return settingsRequest(key)
  })
  await beginRestore(page)
  await page.getByText(/bad archive/).waitFor()
  assert.equal(await page.locator('input[value="keep draft"]').count(), 1)
  assert.equal(await page.getByRole('button', { name: '保存更改' }).isEnabled(), true)
})

test('reauthorization keeps polling when only the previous binding survives an error', async t => {
  let polls = 0
  let reads = 0
  const page = await openPage(t, '/web/trakt', key => {
    if (key === 'GET /Linlang/Scrobble/trakt/Status') {
      return { json: {
        Provider: 'trakt', Configured: true, Connected: true, RemoteUsername: 'original',
        AvailableLibraries: [], ExcludedLibraryIds: [], LastSyncAt: ++reads > 1 ? '2026-06-05T12:00:02Z' : null,
      } }
    }
    if (key === 'GET /Linlang/Scrobble/trakt/Logs') return { json: [] }
    if (key === 'POST /Linlang/Scrobble/trakt/DeviceCode') {
      return { json: { UserCode: 'NEWCODE', ActivateUrl: 'https://trakt.tv/activate', ExpiresIn: 90, Interval: 2 } }
    }
    if (key === 'POST /Linlang/Scrobble/trakt/DevicePoll') {
      if (++polls === 1) return { status: 429, headers: { 'retry-after': '9' } }
      return { json: { Status: polls === 2 ? 'pending' : 'authorized', Interval: 4 } }
    }
  }, undefined, true)
  await page.getByRole('button', { name: '重新授权' }).click()
  const code = page.getByText('NEWCODE', { exact: true })
  await code.waitFor()
  await page.clock.fastForward(2000)
  await page.getByText(/本轮等待 9 秒/).waitFor()
  await page.clock.fastForward(9000)
  await page.getByText(/本轮等待 4 秒/).waitFor()
  assert.equal(reads, 2)
  assert.equal(await code.isVisible(), true)
  await page.clock.fastForward(4000)
  await code.waitFor({ state: 'hidden' })
  assert.equal(polls, 3)
})

test('UTC rollover follows a delayed new log even while yesterday remains listed', async t => {
  const before = 'linlangserver.log.2026-06-05'
  const after = 'linlangserver.log.2026-06-06'
  let reads = 0
  const page = await openPage(t, '/web/logs', key => {
    if (key === 'GET /System/Logs/Query') {
      const Items = [{ Name: before, Size: 1 }]
      if (++reads >= 3) Items.push({ Name: after, Size: 1 })
      return {
        headers: { date: new Date(reads === 1 ? '2026-06-05T23:59:00Z' : '2026-06-06T00:00:00Z').toUTCString() },
        json: { Items, TotalRecordCount: Items.length },
      }
    }
    for (const name of [before, after]) {
      if (key === 'GET /System/Logs/' + name + '/Lines') {
        return { json: { Items: [name === before ? 'yesterday' : 'today'], TotalRecordCount: 1 } }
      }
    }
  }, undefined, true)
  await page.getByText('yesterday', { exact: true }).waitFor()
  await page.clock.fastForward(60_000)
  await page.getByText('历史日志').waitFor()
  await page.clock.fastForward(2000)
  await page.getByText('today', { exact: true }).waitFor()
  await page.getByText('实时连接').waitFor()
  assert.equal(reads, 3)
})

async function changeVisibility(page, hidden) {
  await page.evaluate(value => {
    Object.defineProperty(document, 'hidden', { configurable: true, value })
    Object.defineProperty(document, 'visibilityState', { configurable: true, value: value ? 'hidden' : 'visible' })
    document.dispatchEvent(new Event('visibilitychange'))
  }, hidden)
}

test('visibility refresh during revocation cannot leave the old key copyable', async t => {
  const commit = Promise.withResolvers()
  const staleKey = { Id: 77, AppName: 'revoked-app', AccessToken: 'test-token' }
  let deleted = false
  let reads = 0
  const page = await openPage(t, '/web/apikeys', async key => {
    if (key === 'GET /Auth/Keys') {
      reads++
      const Items = deleted ? [] : [staleKey]
      return { json: { Items, TotalRecordCount: Items.length } }
    }
    if (key === 'DELETE /Auth/Keys/77') {
      await commit.promise
      deleted = true
      return { status: 204 }
    }
  })
  await page.getByTitle('撤销').click()
  const dispatched = page.waitForRequest(req => req.method() === 'DELETE')
  await page.getByRole('dialog').getByRole('button', { name: '撤销', exact: true }).click()
  await dispatched
  await changeVisibility(page, true)
  await page.getByText('revoked-app').waitFor({ state: 'hidden' })
  await changeVisibility(page, false)
  await page.getByText('revoked-app').waitFor()
  assert.equal(reads, 2)
  commit.resolve()
  await page.getByText('暂无 API 密钥').waitFor()
  assert.equal(await page.getByTitle('复制').count(), 0)
  assert.equal(await page.getByText('revoked-app').count(), 0)
})

test('a batch keeps permanent and unknown failures across filter changes and partial retries', async t => {
  const ids = ['41', '42', '43', '44']
  const finish = Promise.withResolvers()
  const writes = []
  const filters = []
  const page = await openPage(t, '/web/metadata', async (key, url) => {
    if (key === 'GET /Linlang/Metadata/Issues') {
      const filter = url.searchParams.get('IssueFilter')
      filters.push(filter)
      const Items = ids.map(Id => ({ Id, Name: filter + Id, Type: 'Movie', ProviderIds: {} }))
      return { json: { Items, TotalRecordCount: ids.length, PendingQueueCount: 0, FailedCount: 0, NoMatchCount: 0 } }
    }
    if (key.startsWith('POST /Items/')) {
      const id = url.pathname.split('/').at(-1)
      writes.push(id)
      if (id === '41') await finish.promise
      if (id === '42') return { status: 400 }
      if (id === '43' && writes.filter(value => value === id).length === 1) return { status: 429 }
      if (id === '44') return { status: 500 }
      return { status: 204 }
    }
    return libraryRequest(key)
  })
  await page.locator('thead input[type=checkbox]').check()
  const writing = page.waitForRequest(req => req.url().endsWith('/Items/41'))
  await page.getByRole('button', { name: '锁定', exact: true }).click()
  await writing
  await page.getByRole('group', { name: '元数据问题' }).getByRole('button', { name: '缺简介' }).click()
  await page.getByText('missing_overview41', { exact: true }).first().waitFor()
  finish.resolve()
  await page.getByText(/失败编号：42、43。结果未确认，请核对：44/).waitFor()
  const reloaded = page.waitForResponse(res => res.url().includes('/Linlang/Metadata/Issues'))
  await page.getByRole('button', { name: '重试暂时失败项' }).click()
  await reloaded
  await page.getByText(/失败编号：42。结果未确认，请核对：44/).waitFor()
  assert.deepEqual(writes.sort(), ['41', '42', '43', '43', '44'])
  assert.deepEqual(filters, ['all', 'missing_overview', 'missing_overview', 'missing_overview'])
})

test('metadata completion after a socket reconnect still triggers a fresh item read', async t => {
  const sockets = []
  let name = 'before'
  const page = await openPage(t, '/web/media', key => {
    if (key === 'GET /Users/admin/Views') return { json: { Items: [{ Id: '12', Name: '电影库', CollectionType: 'movies' }] } }
    if (key === 'GET /Items/Counts') return { json: {} }
    if (key === 'GET /Items') return { json: { Items: [{ Id: '42', Name: name, Type: 'Movie' }], TotalRecordCount: 1 } }
    if (key === 'POST /Items/42/Refresh') return { status: 204 }
  }, socket => sockets.push(socket))
  await page.getByText('before', { exact: true }).first().click({ button: 'right' })
  await page.getByRole('button', { name: '刷新元数据', exact: true }).click()
  await page.getByText('刷新元数据请求已提交').waitFor()
  await changeVisibility(page, true)
  name = 'still pending'
  await changeVisibility(page, false)
  await page.getByText('still pending', { exact: true }).first().waitFor()
  assert.equal(sockets.length, 2)
  name = 'complete'
  sockets[1].send(JSON.stringify({ MessageType: 'MetadataRefreshCompleted', Data: { ItemId: 42, Status: 'Completed' } }))
  await page.getByText('complete', { exact: true }).first().waitFor()
})

test('a corrective Posterizarr save resumes paused reads and keeps the banner until both reads succeed', async t => {
  const updated = Promise.withResolvers()
  let config = {
    Enabled: true, ServerUrl: 'https://poster.test', TimeoutMs: 5000, HasApiKey: false, AutoDispatch: false,
    DispatchEpisodes: false, EnableWsSync: false, WsStatus: 'disabled',
  }
  let logReads = 0
  const page = await openPage(t, '/web/posterizarr', async (key, url, req) => {
    if (key === 'GET /Linlang/Posterizarr/Config') return { json: config }
    if (key === 'GET /Linlang/Posterizarr/Logs') {
      if (++logReads === 2) return { status: 400, json: { message: 'bad config' } }
      if (logReads === 3) await updated.promise
      return { json: [] }
    }
    if (key === 'POST /Linlang/Posterizarr/Config') {
      config = { ...config, ...req.postDataJSON() }
      return { json: config }
    }
  }, undefined, true)
  const address = page.getByRole('textbox', { name: '服务器地址' })
  await address.waitFor()
  await page.clock.fastForward(5000)
  const banner = page.getByText(/状态刷新失败：bad config/)
  await banner.waitFor()
  await address.fill('https://corrected.test')
  const resumed = page.waitForRequest(req => req.url().endsWith('/Posterizarr/Logs'))
  await page.getByRole('button', { name: '保存更改' }).click()
  await resumed
  assert.equal(await banner.isVisible(), true)
  updated.resolve()
  await banner.waitFor({ state: 'hidden' })
  assert.equal(logReads, 3)
})

test('an older restore of the same archive cannot release a new ambiguous intent', async t => {
  const freshSettings = Promise.withResolvers()
  let posts = 0
  let reads = 0
  const page = await openPage(t, '/web/settings', async key => {
    if (key === 'POST /Linlang/Backups/test.gz/Restore') {
      posts++
      return { status: 502, body: 'gateway error' }
    }
    if (key === 'GET /Linlang/Backups') {
      const started = ++reads >= 3 ? '2026-11-01T00:00:00Z' : '2026-10-01T00:00:00Z'
      const Status = {
        Running: false, Operation: 'restore', BackupName: 'test.gz', StartedAt: started, Message: 'Restore completed',
      }
      return { json: { Status, Backups: [{ Name: 'test.gz', Size: 10 }] } }
    }
    if (key === 'GET /System/Configuration' && posts) {
      await freshSettings.promise
      return settingsRequest(key, 'restored')
    }
    return settingsRequest(key)
  }, undefined, true)
  await beginRestore(page)
  await page.getByText(/尚未找到本次恢复记录/).waitFor()
  const save = page.getByRole('button', { name: '保存更改' })
  assert.equal(await save.isDisabled(), true)
  const refreshing = page.waitForRequest(req => req.url().endsWith('/System/Configuration'))
  await page.clock.fastForward(1500)
  await refreshing
  assert.equal(await save.isDisabled(), true)
  freshSettings.resolve()
  await page.locator('input[value="restored"]').waitFor()
  assert.equal(posts, 1)
  assert.equal(reads, 3)
})

test('Wave 2 scanner drafts survive blur and section changes and never submit an invalid ratio', async t => {
  const writes = []
  const page = await openPage(t, '/web/settings', (key, url, request) => {
    if (key === 'POST /System/Configuration') {
      writes.push(request.postDataJSON())
      return { status: 204 }
    }
    return settingsRequest(key)
  })
  await page.locator('input[value="initial"]').fill('renamed')
  const scan = page.getByRole('button', { name: '扫描与网络' })
  const general = page.getByRole('button', { name: '常规', exact: true })
  const save = page.getByRole('button', { name: '保存更改' })
  await scan.click()
  const ratio = page.getByLabel('单次最大删除比例 (%)')
  for (const raw of ['200', '', 'bad', '1.2']) {
    await ratio.fill(raw)
    await ratio.blur()
    assert.equal(await ratio.inputValue(), raw)
    assert.equal(await ratio.getAttribute('aria-invalid'), 'true')
    await general.click()
    await page.locator('input[value="renamed"]').waitFor()
    assert.equal(await save.isDisabled(), true)
    await save.evaluate(button => button.form.requestSubmit())
    await scan.click()
    assert.equal(await ratio.inputValue(), raw)
  }
  assert.deepEqual(writes, [])
  await ratio.fill('100')
  await page.getByText(/100% 将关闭/).waitFor()
  await ratio.fill('25')
  await general.click()
  await save.click()
  await page.getByText('设置已保存', { exact: true }).waitFor()
  assert.deepEqual(writes, [{ ServerName: 'renamed', ScanDeleteProtectMaxRatioPercent: 25 }])
})

test('Wave 2 invalid retention remains visible and blocks saving other playback edits', async t => {
  const page = await openPage(t, '/web/playback-stats', key => {
    if (key === 'GET /Linlang/PlaybackStats/Summary') return { status: 500, json: { message: 'summary unavailable' } }
    if (key === 'GET /Linlang/PlaybackStats/Settings') return { json: {
      Enabled: true, RetentionDays: 30, MinDurationSecs: 10, IgnoreShortPlays: true,
      AvailableUsers: [], IgnoredUserIds: [],
    } }
  })
  await page.getByRole('button', { name: '统计设置' }).click()
  await page.getByRole('switch', { name: '启用播放统计采集' }).click()
  const save = page.getByRole('button', { name: '保存设置' })
  const days = page.getByLabel('历史记录保留天数')
  for (const raw of ['', '1.2', 'invalid', '3651']) {
    await days.fill(raw)
    await days.blur()
    assert.equal(await days.inputValue(), raw)
    assert.equal(await days.getAttribute('aria-invalid'), 'true')
    assert.equal(await save.isDisabled(), true)
  }
  await days.fill('0')
  assert.equal(await save.isEnabled(), true)
})

test('Wave 2 idle verification reconciles an unknown restore without repeating the POST', async t => {
  let posts = 0
  let checks = 0
  const page = await openPage(t, '/web/settings', key => {
    if (key === 'POST /Linlang/Backups/test.gz/Restore') {
      posts++
      return { status: 503, body: 'gateway offline' }
    }
    if (key === 'GET /Linlang/Backups') {
      const Status = { Running: false, Operation: null, Message: posts ? 'check ' + ++checks : 'ready' }
      return { json: { Status, Backups: [{ Name: 'test.gz', Size: 10 }] } }
    }
    return settingsRequest(key, posts ? 'fresh baseline' : 'initial')
  }, undefined, true)
  await page.locator('input[value="initial"]').fill('preserve this')
  await page.getByRole('button', { name: '备份与恢复' }).click()
  await page.getByRole('button', { name: '恢复', exact: true }).click()
  await page.getByRole('button', { name: '开始恢复' }).click()
  for (let check = 1; check <= 5; check++) {
    await page.getByText('check ' + check, { exact: true }).waitFor()
    if (check < 5) await page.clock.fastForward(1500)
  }
  await page.getByRole('button', { name: '常规', exact: true }).click()
  const save = page.getByRole('button', { name: '保存更改' })
  assert.equal(await save.isDisabled(), true)
  await page.getByRole('button', { name: '核对并刷新配置' }).click()
  await page.getByText(/结果仍未确认/).waitFor()
  assert.equal(await save.isEnabled(), true)
  assert.equal(await page.locator('input[value="preserve this"]').count(), 1)
  assert.equal(posts, 1)
  assert.equal(checks, 6)
})

test('Wave 2 a failed batch consumes force consent before another run in the same dialog', async t => {
  const requests = []
  const page = await openPage(t, '/web/libraries', (key, url, req) => {
    if (key === 'GET /Linlang/CoverGenerator/Config') return { json: coverConfig() }
    if (key === 'POST /Linlang/CoverGenerator/GenerateBatch') {
      requests.push(req.postDataJSON())
      return { status: 502, json: { message: 'gateway failure ' + requests.length } }
    }
    return libraryRequest(key)
  })
  await page.getByRole('button', { name: '批量生成封面' }).click()
  const dialog = page.getByRole('dialog')
  const force = dialog.getByRole('checkbox', { name: /本次强制覆盖手动封面/ })
  await force.check()
  for (const run of [1, 2]) {
    await dialog.getByRole('button', { name: /一键批量生成封面/ }).click()
    await dialog.getByText('gateway failure ' + run).waitFor()
    assert.equal(await force.isChecked(), false)
  }
  assert.deepEqual(requests.map(request => request.Force), [true, false])
})

test('Wave 2 unsaved scrobble options and active authorization are mutually exclusive', async t => {
  const page = await openPage(t, '/web/trakt', key => {
    if (key === 'GET /Linlang/Scrobble/trakt/Status') return { json: {
      Provider: 'trakt', Configured: true, Connected: true, RemoteUsername: 'original', SyncFavorites: false,
      AvailableLibraries: [{ Id: '1', Name: 'movies' }], ExcludedLibraryIds: [],
    } }
    if (key === 'GET /Linlang/Scrobble/trakt/Logs') return { json: [] }
    if (key === 'POST /Linlang/Scrobble/trakt/DeviceCode') {
      return { json: { UserCode: 'NEWCODE', ActivateUrl: 'https://trakt.tv/activate', ExpiresIn: 90, Interval: 30 } }
    }
  })
  const authorize = page.getByRole('button', { name: '重新授权' })
  const disconnect = page.getByRole('button', { name: '断开连接' })
  const favorite = page.getByRole('switch', { name: '收藏状态同步' })
  await favorite.click()
  assert.equal(await authorize.isDisabled(), true)
  assert.equal(await disconnect.isDisabled(), true)
  await page.getByRole('button', { name: '放弃更改' }).click()
  await authorize.click()
  await page.getByText('NEWCODE', { exact: true }).waitFor()
  assert.equal(await favorite.isDisabled(), true)
  assert.equal(await page.getByRole('button', { name: 'movies' }).isDisabled(), true)
  assert.equal(await disconnect.isDisabled(), true)
  await page.getByRole('button', { name: '取消', exact: true }).click()
  assert.equal(await favorite.isEnabled(), true)
})
