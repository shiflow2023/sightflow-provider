import { mkdir, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { pathToFileURL } from 'node:url'

const DEFAULT_API_DOMAIN = 'api.shiflow.com'
const DEFAULT_APP_TYPE = 'wechat'
const CONNECT_TIMEOUT_MS = 10_000
const RESPONSE_TIMEOUT_MS = 45_000
const IDLE_TIMEOUT_MS = 15_000
const HEARTBEAT_INTERVAL_MS = 20_000

export const manifest = {
  id: 'shiflow',
  apiVersion: 1
}

export function createProvider(context) {
  return new ShiflowProvider(context || {})
}

export const __internals = {
  buildWsUrl,
  buildScreenshotPayload,
  collectActions,
  normalizeScreenshotBase64
}

export default {
  manifest,
  createProvider,
  __internals
}

class ShiflowProvider {
  constructor(context) {
    this.providerConfig = context && context.providerConfig ? context.providerConfig : {}
    this.host = context && context.host ? context.host : {}
    this.transportFactory =
      context && typeof context.__transportFactory === 'function'
        ? context.__transportFactory
        : (options) => new ShiflowWsClient(options)
  }

  async *run(input) {
    this.log(`provider.run input: ${safeJson(summarizeProviderInput(input))}`)
    await this.debugSaveInputScreenshot(input)

    if (!input || !input.screenshot) {
      yield { type: 'skip' }
      return
    }

    const apiKey = readString(this.providerConfig.api_key)
    if (!apiKey) {
      yield { type: 'error', error: '聊天服务缺少接口密钥' }
      return
    }

    let payload
    try {
      payload = buildScreenshotPayload({
        imageBase64: input.screenshot,
        appType: input.appType,
        apiKey
      })
    } catch (error) {
      yield {
        type: 'error',
        error: errorMessage(error, '构造 Shiflow 上传 payload 失败')
      }
      return
    }

    const client = this.transportFactory({
      url: buildWsUrl(),
      host: this.host,
      connectTimeoutMs: CONNECT_TIMEOUT_MS,
      responseTimeoutMs: RESPONSE_TIMEOUT_MS,
      idleTimeoutMs: IDLE_TIMEOUT_MS,
      heartbeatIntervalMs: HEARTBEAT_INTERVAL_MS
    })

    let hasAnyAction = false
    let replyBuffer = ''
    let sawKeyboard = false
    let sawReplyEnd = false
    let shouldSkip = false

    try {
      await client.connect()
      client.send(payload)

      for await (const message of client.stream()) {
        const actions = collectActions(message)
        if (!actions.length) {
          this.log(`ignored non-action message: ${safeJson(message)}`)
          continue
        }

        hasAnyAction = true

        for (const action of actions) {
          const actionName = readString(action && action.action)
          const actionData = toText(action && action.data)
          const isEnd = readIsEnd(action, message)

          switch (actionName) {
            case 'thinking':
            case 'model-thinking':
              if (actionData) {
                yield { type: 'thinking', content: actionData }
              }
              break

            case 'keyboard':
              sawKeyboard = true
              replyBuffer += actionData
              if (isEnd) {
                sawReplyEnd = true
              }
              break

            case 'stop-reply':
              shouldSkip = true
              sawReplyEnd = true
              break

            case 'error':
              yield {
                type: 'error',
                error: actionData || 'Shiflow provider 返回 error action'
              }
              return

            case 'qps-limit':
              yield {
                type: 'error',
                error: actionData || 'Shiflow provider 命中 QPS limit'
              }
              return

            default:
              yield {
                type: 'error',
                error: `Unsupported Shiflow action in chat-only provider: ${actionName || 'unknown'}`
              }
              return
          }
        }

        if (shouldSkip || sawReplyEnd) {
          break
        }
      }
    } catch (error) {
      this.log(`provider error: ${errorMessage(error, 'unknown error')}`)
      yield {
        type: 'error',
        error: errorMessage(error, 'Shiflow provider 调用失败')
      }
      return
    } finally {
      if (client && typeof client.close === 'function') {
        await client.close()
      }
    }

    if (shouldSkip) {
      yield { type: 'skip' }
      return
    }

    if (sawKeyboard) {
      const reply = replyBuffer.trim()
      if (reply) {
        yield { type: 'reply_text', content: reply }
      } else {
        yield { type: 'skip' }
      }
      return
    }

    if (!hasAnyAction) {
      yield { type: 'error', error: 'Shiflow provider 未返回任何 action' }
      return
    }

    yield { type: 'error', error: 'Shiflow provider 未返回可终止的聊天 action' }
  }

  log(message) {
    if (this.host && typeof this.host.log === 'function') {
      this.host.log(message)
    }
  }

  async debugSaveInputScreenshot(input) {
    try {
      const screenshotPath = await saveProviderInputScreenshot(input)
      if (screenshotPath) {
        this.log(`provider.run screenshot saved: ${screenshotPath}`)
        this.log(`provider.run screenshot file url: ${pathToFileURL(screenshotPath).href}`)
      }
    } catch (error) {
      this.log(`provider.run screenshot save failed: ${errorMessage(error, 'unknown error')}`)
    }
  }
}

class ShiflowWsClient {
  constructor(options) {
    this.url = options.url
    this.host = options.host || {}
    this.connectTimeoutMs = options.connectTimeoutMs || CONNECT_TIMEOUT_MS
    this.responseTimeoutMs = options.responseTimeoutMs || RESPONSE_TIMEOUT_MS
    this.idleTimeoutMs = options.idleTimeoutMs || IDLE_TIMEOUT_MS
    this.heartbeatIntervalMs = options.heartbeatIntervalMs || HEARTBEAT_INTERVAL_MS
    this.WebSocketImpl = options.WebSocketImpl || resolveWebSocketImpl()

    this.socket = null
    this.responseTimer = null
    this.idleTimer = null
    this.heartbeatTimer = null

    this.isClosed = false
    this.streamError = null
    this.resolveNext = null
    this.messageQueue = []
  }

  clearTimers() {
    if (this.responseTimer) clearTimeout(this.responseTimer)
    if (this.idleTimer) clearTimeout(this.idleTimer)
    if (this.heartbeatTimer) clearInterval(this.heartbeatTimer)
    this.responseTimer = null
    this.idleTimer = null
    this.heartbeatTimer = null
  }

  resetIdleTimer() {
    if (this.idleTimer) clearTimeout(this.idleTimer)
    this.idleTimer = setTimeout(() => {
      this.abortStream(new Error(`Shiflow WS idle timeout after ${this.idleTimeoutMs}ms`))
    }, this.idleTimeoutMs)
  }

  abortStream(error) {
    if (this.isClosed) return
    this.streamError = error
    this.close()
  }

  connect() {
    return new Promise((resolve, reject) => {
      if (!this.WebSocketImpl) {
        return reject(new Error('Current runtime does not expose WebSocket'))
      }

      let opened = false

      try {
        this.socket = new this.WebSocketImpl(this.url)
      } catch (error) {
        return reject(error instanceof Error ? error : new Error(String(error)))
      }

      const connectTimer = setTimeout(() => {
        reject(new Error(`Shiflow WS connect timeout after ${this.connectTimeoutMs}ms`))
        this.close()
      }, this.connectTimeoutMs)

      addSocketListener(this.socket, 'open', () => {
        opened = true
        clearTimeout(connectTimer)

        this.responseTimer = setTimeout(() => {
          this.abortStream(new Error(`Shiflow WS response timeout after ${this.responseTimeoutMs}ms`))
        }, this.responseTimeoutMs)

        this.resetIdleTimer()

        if (this.heartbeatIntervalMs > 0) {
          this.heartbeatTimer = setInterval(() => {
            try {
              if (this.socket && getReadyState(this.socket) === 1) {
                this.socket.send('ping')
              }
            } catch (error) {
              this.log(`heartbeat send failed: ${errorMessage(error, 'unknown error')}`)
            }
          }, this.heartbeatIntervalMs)
        }

        resolve()
      })

      addSocketListener(this.socket, 'error', (event) => {
        if (!opened) {
          clearTimeout(connectTimer)
          reject(normalizeSocketError(event))
        } else {
          this.abortStream(normalizeSocketError(event))
        }
      })

      addSocketListener(this.socket, 'message', (event) => {
        this.resetIdleTimer()
        const raw = decodeSocketMessage(event)
        if (!raw || raw === 'pong') return

        try {
          this.messageQueue.push(JSON.parse(raw))
          if (this.resolveNext) this.resolveNext()
        } catch (error) {
          this.log(`ignored non-JSON WS message: ${raw}`)
        }
      })

      addSocketListener(this.socket, 'close', (event) => {
        if (!opened) {
          clearTimeout(connectTimer)
          reject(new Error(`Shiflow WS closed before open${formatCloseSuffix(event && event.code, event && event.reason)}`))
        }
        this.close()
      })
    })
  }

  send(payload) {
    if (!this.socket || getReadyState(this.socket) !== 1) {
      throw new Error('WebSocket is not open')
    }
    try {
      this.socket.send(JSON.stringify(payload))
    } catch (error) {
      this.abortStream(error instanceof Error ? error : new Error(String(error)))
    }
  }

  async *stream() {
    try {
      while (!this.isClosed || this.messageQueue.length > 0) {
        if (this.streamError) throw this.streamError

        if (this.messageQueue.length > 0) {
          yield this.messageQueue.shift()
        } else {
          await new Promise(resolve => this.resolveNext = resolve)
        }
      }
      if (this.streamError) throw this.streamError
    } finally {
      this.close()
    }
  }

  async close() {
    if (this.isClosed) return
    this.isClosed = true
    this.clearTimers()

    if (this.resolveNext) {
      this.resolveNext()
      this.resolveNext = null
    }

    if (!this.socket) return
    const socket = this.socket
    this.socket = null

    try {
      if (getReadyState(socket) === 0 || getReadyState(socket) === 1) {
        socket.close(1000, 'done')
      }
    } catch (error) {
      this.log(`socket close failed: ${errorMessage(error, 'unknown error')}`)
    }
  }

  log(message) {
    if (this.host && typeof this.host.log === 'function') {
      this.host.log(message)
    }
  }
}

function buildWsUrl(apiDomain) {
  const domain = readString(apiDomain) || DEFAULT_API_DOMAIN
  if (domain.startsWith('ws://') || domain.startsWith('wss://')) {
    return domain
  }
  return `wss://${domain}/ws/shiflow/open/stream/chats`
}

function buildScreenshotPayload(options) {
  const imageBase64 = normalizeScreenshotBase64(options.imageBase64)
  if (!imageBase64) {
    throw new Error('缺少截图数据')
  }

  return {
    api_key: options.apiKey,
    base64_data: imageBase64,
    app_type: mapProviderAppType(options.appType)
  }
}

function collectActions(message) {
  if (!message || typeof message !== 'object') {
    return []
  }
  if (Array.isArray(message.actions)) {
    return message.actions.filter((item) => item && typeof item === 'object')
  }
  if (typeof message.action === 'string') {
    return [message]
  }
  return []
}

function readIsEnd(action, message) {
  if (action && typeof action.is_end === 'boolean') {
    return action.is_end
  }
  if (message && typeof message.is_end === 'boolean') {
    return message.is_end
  }
  return true
}

function normalizeScreenshotBase64(screenshot) {
  const raw = String(screenshot || '')
  const marker = 'base64,'
  const markerIndex = raw.indexOf(marker)
  return markerIndex === -1 ? raw : raw.slice(markerIndex + marker.length)
}

function mapProviderAppType(appType) {
  const raw = readString(appType).toLowerCase()
  if (!raw || raw === 'personal' || raw === 'wechat') {
    return 'wechat'
  }
  return raw || DEFAULT_APP_TYPE
}

function decodeSocketMessage(event) {
  if (typeof event === 'string') return event
  if (event && typeof event.data === 'string') return event.data
  if (event && event.data && typeof event.data.text === 'function') {
    return event.data.text()
  }
  if (event && event.data instanceof Uint8Array) {
    return Buffer.from(event.data).toString('utf8')
  }
  return ''
}

function addSocketListener(socket, eventName, handler) {
  if (socket && typeof socket.addEventListener === 'function') {
    socket.addEventListener(eventName, handler)
    return
  }
  if (socket && typeof socket.on === 'function') {
    socket.on(eventName, handler)
  }
}

function getReadyState(socket) {
  return socket && typeof socket.readyState === 'number' ? socket.readyState : 3
}

function resolveWebSocketImpl() {
  if (typeof WebSocket !== 'undefined') {
    return WebSocket
  }
  return null
}

function normalizeSocketError(event) {
  if (event instanceof Error) return event
  if (event && event.error instanceof Error) return event.error
  return new Error('Shiflow WS connection error')
}

function formatCloseSuffix(code, reason) {
  const codePart = typeof code === 'number' ? ` (code ${code})` : ''
  const reasonPart = reason ? `: ${reason}` : ''
  return `${codePart}${reasonPart}`
}

function readString(value) {
  return typeof value === 'string' ? value.trim() : ''
}

function toText(value) {
  if (typeof value === 'string') return value
  if (value === null || value === undefined) return ''
  if (typeof value === 'object') return safeJson(value)
  return String(value)
}

function errorMessage(error, fallback) {
  if (error instanceof Error && error.message) {
    return error.message
  }
  if (typeof error === 'string' && error) {
    return error
  }
  return fallback
}

function safeJson(value) {
  try {
    return JSON.stringify(value)
  } catch (error) {
    return `[unserializable: ${errorMessage(error, 'unknown error')}]`
  }
}

function summarizeProviderInput(input) {
  if (!input || typeof input !== 'object') {
    return input
  }

  const screenshot = typeof input.screenshot === 'string' ? input.screenshot : ''

  return {
    ...input,
    screenshot:
      screenshot.length > 120 ? `${screenshot.slice(0, 120)}...(truncated)` : screenshot,
    screenshotLength: screenshot.length
  }
}

async function saveProviderInputScreenshot(input) {
  if (!input || typeof input !== 'object' || typeof input.screenshot !== 'string' || !input.screenshot) {
    return ''
  }

  const imageBase64 = normalizeScreenshotBase64(input.screenshot)
  if (!imageBase64) {
    return ''
  }

  const extension = detectScreenshotExtension(input.screenshot)
  const debugDir = join(tmpdir(), 'thiflow-sight-provider-inputs')
  const filePath = join(debugDir, `provider-input-${Date.now()}-${Math.random().toString(36).slice(2, 10)}.${extension}`)

  await mkdir(debugDir, { recursive: true })
  await writeFile(filePath, Buffer.from(imageBase64, 'base64'))

  return filePath
}

function detectScreenshotExtension(screenshot) {
  const raw = typeof screenshot === 'string' ? screenshot : ''
  if (raw.startsWith('data:image/jpeg;') || raw.startsWith('data:image/jpg;')) return 'jpg'
  if (raw.startsWith('data:image/webp;')) return 'webp'
  if (raw.startsWith('data:image/gif;')) return 'gif'
  return 'png'
}
