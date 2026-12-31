import test from 'node:test'
import assert from 'node:assert/strict'
import {
  fetchLogTail,
  isActiveLogFile,
  logSelection,
  utcDay,
  parseLogStreamMessage,
} from '../src/pages/logsLogic.js'

test('parseLogStreamMessage extracts LogLines payloads and ignores malformed or unrelated messages', () => {
  assert.deepEqual(
    parseLogStreamMessage(JSON.stringify({ MessageType: 'LogLines', Data: { Lines: ['a', 123, 'b'] } })),
    ['a', 'b'],
  )
  assert.deepEqual(parseLogStreamMessage(JSON.stringify({ MessageType: 'KeepAlive' })), [])
  assert.deepEqual(parseLogStreamMessage('not-json'), [])
})

test('log activity uses UTC boundaries and keeps undated logs live', () => {
  const day = utcDay(Date.parse('2026-04-02T08:00:00+08:00'))
  assert.equal(isActiveLogFile('linlangserver.log.2026-04-01', day), false)
  assert.ok(isActiveLogFile('linlangserver.log.2026-04-02', day))
  assert.ok(isActiveLogFile('linlangserver.log', day))
})

test('a reconnect reads the actual file tail, including duplicates and intervening appends', async () => {
  const disk = Array.from({ length: 500 }, (_, i) => String(i))
  const calls: number[] = []
  const result = await fetchLogTail(async (start, limit) => {
    calls.push(start)
    if (calls.length === 2) disk.push('B', 'B')
    return { Items: disk.slice(start, start + limit), TotalRecordCount: disk.length }
  }, 3)
  assert.deepEqual(calls, [0, 497])
  assert.deepEqual(result, { lines: ['499', 'B', 'B'], total: 502 })
})

test('truncation repositions the read and incomplete responses are rejected', async () => {
  const disk = ['new', 'new']
  const result = await fetchLogTail(async start => ({ Items: disk.slice(start), TotalRecordCount: 2 }), 10, 800)
  assert.deepEqual(result, { lines: disk, total: 2 })
  await assert.rejects(fetchLogTail(async () => ({ Items: [], TotalRecordCount: 2 }), 10), /不完整/)
})

test('UTC followers wait for the new file while deliberate historical selections remain pinned', () => {
  const previous = { Name: 'linlangserver.log.2026-04-01' }
  const latest = { Name: 'linlangserver.log.2026-04-02' }
  const day = '2026-04-02'
  assert.deepEqual(logSelection([previous], day, null), { name: previous.Name, waiting: true })
  assert.deepEqual(logSelection([previous, latest], day, null), { name: latest.Name, waiting: false })
  assert.deepEqual(logSelection([previous, latest], day, previous.Name), { name: previous.Name, waiting: false })
})
