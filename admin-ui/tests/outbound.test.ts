import test from 'node:test'
import assert from 'node:assert/strict'
import { parseCustomHeadersText, parseOutboundOrigin, parseOutboundUrl } from '../src/lib/outbound.js'

test('parseOutboundOrigin canonicalizes valid HTTP(S) origins and rejects unsafe inputs', () => {
  assert.equal(parseOutboundOrigin(''), '')
  assert.equal(parseOutboundOrigin('   '), '')
  assert.equal(parseOutboundOrigin('', { allowEmpty: false }), null)
  assert.equal(parseOutboundOrigin('HTTPS://Example.COM:443/path'), 'https://example.com')
  assert.equal(parseOutboundOrigin('http://[::1]:19798/api'), 'http://[::1]:19798')
  assert.equal(parseOutboundOrigin('https://example.com:8443/hook?token=abc', { allowQuery: true }), 'https://example.com:8443')
  assert.equal(parseOutboundOrigin('https://example.com/hook?token=abc'), null)

  for (const invalid of [
    'ftp://example.com',
    'http://user:pass@example.com',
    'https://@example.com',
    'https://example.com#section',
    'https://example.com/a\\b',
    'https://example.com/a\nb',
    'https://example.com/a\u0000b',
    'https:///example.com',
    'https://',
    'not-a-url',
  ]) {
    assert.equal(parseOutboundOrigin(invalid), null, invalid)
  }

  assert.equal(parseOutboundUrl('http://example.com', { protocols: ['https:'] }), null)
  assert.equal(parseOutboundUrl('https://example.com/a/../b', { protocols: ['https:'], rejectDotDot: true }), null)
  assert.equal(parseOutboundUrl('https://example.com/%2e%2e/b', { protocols: ['https:'], rejectDotDot: true }), null)
  assert.equal(
    parseOutboundUrl('https://proxy.example.com/Telegram/', { protocols: ['https:'], rejectDotDot: true })?.href,
    'https://proxy.example.com/Telegram/',
  )
})

test('parseCustomHeadersText parses RFC header lines and rejects malformed or duplicate headers', () => {
  assert.deepEqual(parseCustomHeadersText(' \r\n\t '), { headers: {} })
  assert.deepEqual(
    parseCustomHeadersText(' Authorization: Bearer tok:123 \r\n\r\nX-Custom_1 : value '),
    { headers: { Authorization: 'Bearer tok:123', 'X-Custom_1': 'value' } },
  )

  for (const [input, expectedFragment] of [
    ['missing-colon', '第 1 行请求头格式错误'],
    [': empty-name', '第 1 行请求头格式错误'],
    ['Bad Name: secret', '第 1 行请求头格式错误'],
    ['X-Empty:   ', '第 1 行请求头格式错误'],
    ['X-Ctrl: bad\u0000val', '第 1 行请求头格式错误'],
    ['X-Key: one\nX-Key: two', '第 2 行请求头名称重复'],
    ['X-Key: one\n\nx-key: two', '第 3 行请求头名称重复'],
  ] as const) {
    const result = parseCustomHeadersText(input)
    assert.ok(result.error?.includes(expectedFragment), `${input} -> ${result.error}`)
    assert.deepEqual(result.headers, {})
    assert.equal(result.error?.includes('secret'), false)
    assert.equal(result.error?.includes('two'), false)
  }
})
