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

test('single-pass tail read returns trailing lines, total count, and allows byte-capped tails', async () => {
  const calls: number[] = []
  const result = await fetchLogTail(async limit => {
    calls.push(limit)
    return { Items: ['499', 'B', 'B'], TotalRecordCount: 502 }
  }, 3)
  assert.deepEqual(calls, [3])
  assert.deepEqual(result, { lines: ['499', 'B', 'B'], total: 502 })
  const byteCapped = await fetchLogTail(async () => ({ Items: ['huge-line'], TotalRecordCount: 50 }), 10)
  assert.deepEqual(byteCapped, { lines: ['huge-line'], total: 50 })
})

test('tail read rejects malformed, oversized, or empty non-zero responses', async () => {
  const empty = await fetchLogTail(async () => ({ Items: [], TotalRecordCount: 0 }), 10)
  assert.deepEqual(empty, { lines: [], total: 0 })
  await assert.rejects(fetchLogTail(async () => ({ Items: [], TotalRecordCount: 2 }), 10), /不完整/)
  await assert.rejects(fetchLogTail(async () => ({ Items: ['a', 'b', 'c'], TotalRecordCount: 2 }), 10), /不完整/)
  await assert.rejects(fetchLogTail(async () => ({ Items: ['a', 'b', 'c'], TotalRecordCount: 5 }), 2), /不完整/)
})

test('UTC followers wait for the new file while deliberate historical selections remain pinned', () => {
  const previous = { Name: 'linlangserver.log.2026-04-01' }
  const latest = { Name: 'linlangserver.log.2026-04-02' }
  const day = '2026-04-02'
  assert.deepEqual(logSelection([previous], day, null), { name: previous.Name, waiting: true })
  assert.deepEqual(logSelection([previous, latest], day, null), { name: latest.Name, waiting: false })
  assert.deepEqual(logSelection([previous, latest], day, previous.Name), { name: previous.Name, waiting: false })
})
