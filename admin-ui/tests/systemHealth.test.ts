import assert from 'node:assert/strict'
import test from 'node:test'
import { api, type SystemHealthItem } from '../src/api.js'
import { healthAction, healthReport } from '../src/pages/systemHealth.js'

const task: SystemHealthItem = {
  Kind: 'Task', Status: 'Error', Name: '扫库', Message: '同步智能合集失败', Id: 'scan-1',
}
const broken: SystemHealthItem = {
  Kind: 'SmartCollection', Status: 'Error', Name: '精选', Message: '规则损坏', Id: '1200',
}
const valid: SystemHealthItem = { ...broken, Id: '1201', Status: 'Ok', Message: '规则有效' }
const skipped: SystemHealthItem = { Kind: 'Database', Status: 'Skipped', Name: 'Redis', Message: '未启用' }

test('failed checks retain reasons and come first without hiding skipped or healthy checks', () => {
  const items = [valid, task, skipped, broken]
  assert.deepEqual(healthReport(items), {
    errors: 2, passed: 1, skipped: 1, items: [task, broken, skipped, valid],
  })
  assert.deepEqual(items, [valid, task, skipped, broken])
  assert.equal(healthAction(valid), null)
  assert.equal(healthAction(skipped), null)
})

test('health actions target a single task or the affected BoxSet independently of the rules list', () => {
  assert.equal(healthAction({ ...task, Id: 'scan/1' })?.to, '/logs')
  assert.equal(healthAction(task)?.to, '/tasks?task=scan-1')
  assert.equal(healthAction(broken)?.to, '/media?item=1200')
  assert.deepEqual(healthAction({ ...task, Id: undefined }), { label: '查看日志', to: '/logs' })
  assert.equal(healthAction({ ...broken, Id: undefined })?.to, '/logs')
  assert.equal(healthAction({ ...task, Kind: 'Mount' })?.to, '/libraries')
  assert.equal(healthAction({ ...task, Kind: 'Tmdb' })?.to, '/settings?section=metadata')
})

test('empty or unknown results cannot be shown as successful checks', () => {
  assert.throws(() => healthReport([]), /没有返回/)
  const unknown = { ...task, Status: 'Unknown' }
  assert.throws(() => healthReport([valid, unknown as SystemHealthItem]), /未知状态/)
})

test('a failed task opens by ID even if another task blocks the full schedule list', async () => {
  const fetch = globalThis.fetch
  const storage = Object.getOwnPropertyDescriptor(globalThis, 'localStorage')
  const paths: string[] = []
  try {
    const auth = JSON.stringify({ token: 'mock', userId: 'admin', serverId: 'server', epoch: '1' })
    Object.defineProperty(globalThis, 'localStorage', {
      configurable: true,
      value: { getItem: (key: string) => (key === 'linlang-auth' ? auth : null) },
    })
    globalThis.fetch = async (path, init) => {
      assert.equal(init?.method, 'GET')
      paths.push(String(path))
      if (path === '/Linlang/System/Health') return Response.json({ Items: [task] })
      if (path === '/ScheduledTasks/scan-1') return Response.json({ Id: task.Id, Name: task.Name })
      return new Response('任务触发器损坏', { status: 500 })
    }
    const { Items } = await api.getSystemHealth()
    const action = healthAction(Items[0])
    assert.ok(action)
    const id = new URL(action.to, 'https://linlang.invalid').searchParams.get('task')
    assert.ok(id)
    assert.equal((await api.getScheduledTask(id)).Id, task.Id)
    assert.deepEqual(paths, ['/Linlang/System/Health', '/ScheduledTasks/scan-1'])
  } finally {
    globalThis.fetch = fetch
    if (storage) Object.defineProperty(globalThis, 'localStorage', storage)
    else Reflect.deleteProperty(globalThis, 'localStorage')
  }
})
