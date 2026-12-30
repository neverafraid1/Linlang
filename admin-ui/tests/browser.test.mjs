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

async function openPage(t, path, respond) {
  const page = await browser.newPage({ serviceWorkers: 'block' })
  page.setDefaultTimeout(5000)
  const errors = []
  t.after(async () => {
    await page.close()
    assert.deepEqual(errors, [])
  })
  page.on('pageerror', error => errors.push(error.message))
  await page.addInitScript(() => {
    localStorage.setItem('userId', 'admin')
    localStorage.setItem('token', 'browser-test')
  })
  await page.routeWebSocket('**/*', () => {})
  await page.route('**/*', route => {
    const req = route.request()
    const url = new URL(req.url())
    const key = req.method() + ' ' + url.pathname
    if (url.origin === origin) {
      if (url.pathname === path) return route.fulfill(assets.get('/web/index.html'))
      if (assets.has(url.pathname)) return route.fulfill(assets.get(url.pathname))
      if (key === 'GET /System/Info') return route.fulfill({ json: { Version: 'test' } })
      if (key === 'GET /Users/admin') {
        return route.fulfill({ json: { Id: 'admin', Name: 'Admin', Policy: { IsAdministrator: true } } })
      }
      const reply = respond(key, url, req)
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
