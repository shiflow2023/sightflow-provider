import assert from 'node:assert/strict'
import test from 'node:test'

import * as providerBundle from '../provider.bundle.mjs'

const ONE_BY_ONE_PNG =
  'data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO7ZtO0AAAAASUVORK5CYII='

test('buildWsUrl uses the current open stream chats endpoint', () => {
  assert.equal(
    providerBundle.__internals.buildWsUrl(),
    'wss://api.shiflow.com/ws/shiflow/open/stream/chats'
  )
})

test('buildScreenshotPayload maps input to api_key, image_base64 and app_type', () => {
  const payload = providerBundle.__internals.buildScreenshotPayload({
    imageBase64: ONE_BY_ONE_PNG,
    appType: 'personal',
    apiKey: 'key-123'
  })

  assert.equal(payload.image_base64.startsWith('data:'), false)
  assert.equal(payload.api_key, 'key-123')
  assert.equal(payload.app_type, 'wechat')
})

test('provider translates thinking and keyboard stream into reply_text', async () => {
  const capture = {}
  const provider = providerBundle.createProvider({
    providerConfig: {
      api_key: 'key-123'
    },
    host: {
      platform: 'darwin',
      appVersion: '9.9.9'
    },
    __transportFactory: () => ({
      async *stream(payload) {
        capture.payload = payload
        yield { action: 'thinking', data: '正在分析', is_end: false }
        yield { action: 'keyboard', data: '你', is_end: false }
        yield { action: 'keyboard', data: '好', is_end: true }
      },
      async close() {}
    })
  })

  const events = await collectEvents(provider.run({ screenshot: ONE_BY_ONE_PNG, appType: 'personal' }))

  assert.deepEqual(events, [
    { type: 'thinking', content: '正在分析' },
    { type: 'reply_text', content: '你好' }
  ])
  assert.equal(capture.payload.api_key, 'key-123')
  assert.equal(capture.payload.app_type, 'wechat')
  assert.equal(capture.payload.image_base64.startsWith('data:'), false)
})

test('provider maps stop-reply to skip', async () => {
  const provider = providerBundle.createProvider({
    providerConfig: { api_key: 'key-123' },
    host: { platform: 'darwin', appVersion: '1.0.0' },
    __transportFactory: () => ({
      async *stream() {
        yield { action: 'stop-reply', data: '无需回复', is_end: true }
      },
      async close() {}
    })
  })

  const events = await collectEvents(provider.run({ screenshot: ONE_BY_ONE_PNG, appType: 'enterprise' }))

  assert.deepEqual(events, [{ type: 'skip' }])
})

test('provider maps qps-limit to error', async () => {
  const provider = providerBundle.createProvider({
    providerConfig: { api_key: 'key-123' },
    host: { platform: 'darwin', appVersion: '1.0.0' },
    __transportFactory: () => ({
      async *stream() {
        yield { action: 'qps-limit', data: '限流中，请稍后', is_end: true }
      },
      async close() {}
    })
  })

  const events = await collectEvents(provider.run({ screenshot: ONE_BY_ONE_PNG, appType: 'whatsapp' }))

  assert.deepEqual(events, [{ type: 'error', error: '限流中，请稍后' }])
})

test('provider fails fast on unsupported action', async () => {
  const provider = providerBundle.createProvider({
    providerConfig: { api_key: 'key-123' },
    host: { platform: 'darwin', appVersion: '1.0.0' },
    __transportFactory: () => ({
      async *stream() {
        yield { action: 'vision_prompt', data: 'check again', is_end: true }
      },
      async close() {}
    })
  })

  const events = await collectEvents(provider.run({ screenshot: ONE_BY_ONE_PNG, appType: 'personal' }))

  assert.deepEqual(events, [
    {
      type: 'error',
      error: 'Unsupported Shiflow action in chat-only provider: vision_prompt'
    }
  ])
})

async function collectEvents(iterable) {
  const events = []
  for await (const event of iterable) {
    events.push(event)
  }
  return events
}
