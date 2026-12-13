import { randomBytes, randomUUID } from 'node:crypto'
import { createServer, type Server as HttpServer } from 'node:http'
import { Socket as NetSocket } from 'node:net'
import { setFlagsFromString } from 'node:v8'
import { runInNewContext } from 'node:vm'
import { memory } from '@boringnode/bus/transports/memory'
import { test } from '@japa/runner'
import { WebSocket } from 'ws'
import { BaseChannel, SocketResponseError } from '../src/base_channel.js'
import { ChannelRouter } from '../src/channel_router.js'
import { ClientPresenceSnapshot } from '../src/client/presence_snapshot.js'
import { onMessage } from '../src/decorators.js'
import { PresenceManager } from '../src/presence_manager.js'
import { isRecord, SERVER_DISCONNECT_CODE, SERVICE_RESTART_CODE } from '../src/shared_types.js'
import { broadcastChannel } from '../src/tracing_channels.js'
import { RecordingLogger } from './helpers/logger.js'
import { present } from './helpers/present.js'
import { SocketService } from './helpers/socket_service.js'
import type { SocketTransportConfig } from '../src/socket_bus.js'
import type { SocketConfig } from '../src/types.js'
import type { SocketBroadcastMessage } from '../src/types/tracing_channels.js'
import type { Transport } from '@boringnode/bus/types/core'
import type { TracingChannelSubscribers } from 'node:diagnostics_channel'

type SocketAuthenticate = NonNullable<NonNullable<SocketConfig['websocket']>['authenticate']>

async function listen(httpServer: HttpServer): Promise<number> {
  await new Promise<void>((resolve) => {
    httpServer.listen(0, '127.0.0.1', resolve)
  })

  const address = httpServer.address()

  if (!address || typeof address === 'string') {
    throw new Error('Unable to resolve test server port')
  }

  return address.port
}

async function closeHttpServer(httpServer: HttpServer): Promise<void> {
  if (!httpServer.listening) {
    return
  }

  await new Promise<void>((resolve, reject) => {
    httpServer.close((error) => {
      if (error) {
        reject(error)
      } else {
        resolve()
      }
    })
  })
}

async function waitFor(assertion: () => boolean, timeout = 5000): Promise<void> {
  const startedAt = Date.now()

  while (Date.now() - startedAt < timeout) {
    if (assertion()) {
      return
    }

    await new Promise((resolve) => setTimeout(resolve, 25))
  }

  throw new Error('Timed out waiting for assertion')
}

/** Runs full garbage collections so tests can observe what stays reachable. */
async function collectGarbage(): Promise<void> {
  setFlagsFromString('--expose_gc')
  const gc: () => void = runInNewContext('gc')

  for (let i = 0; i < 5; i++) {
    gc()
    await new Promise<void>((resolve) => setImmediate(resolve))
  }
}

async function sleep(ms: number): Promise<void> {
  await new Promise((resolve) => setTimeout(resolve, ms))
}

async function mustResolve(promise: Promise<void>, timeout = 250): Promise<void> {
  let timeoutId: ReturnType<typeof setTimeout> | undefined

  try {
    await Promise.race([
      promise,
      new Promise<never>((_, reject) => {
        timeoutId = setTimeout(() => reject(new Error('Promise did not resolve')), timeout)
      }),
    ])
  } finally {
    clearTimeout(timeoutId)
  }
}

async function connectClient(port: number): Promise<WebSocket> {
  const client = new WebSocket(`ws://127.0.0.1:${port}/socket`)

  await new Promise<void>((resolve, reject) => {
    client.once('open', resolve)
    client.once('error', reject)
  })

  return client
}

async function upgradeRawWebSocket(port: number, path = '/socket', headers: string[] = []) {
  const client = new NetSocket()
  const key = randomBytes(16).toString('base64')

  await new Promise<void>((resolve, reject) => {
    client.once('error', reject)
    client.connect(port, '127.0.0.1', resolve)
  })

  client.write(
    [
      `GET ${path} HTTP/1.1`,
      `Host: 127.0.0.1:${port}`,
      'Upgrade: websocket',
      'Connection: Upgrade',
      `Sec-WebSocket-Key: ${key}`,
      'Sec-WebSocket-Version: 13',
      ...headers,
      '',
      '',
    ].join('\r\n'),
  )

  const response = await new Promise<string>((resolve, reject) => {
    let response = ''

    const timeout = setTimeout(() => {
      client.off('data', onData)
      reject(new Error('Timed out waiting for raw WebSocket handshake'))
    }, 1000)

    function onData(chunk: Buffer) {
      response += chunk.toString('latin1')

      if (!response.includes('\r\n\r\n')) {
        return
      }

      clearTimeout(timeout)
      client.off('data', onData)
      resolve(response)
    }

    client.on('data', onData)
  })

  return { client, response }
}

async function connectRawWebSocket(port: number): Promise<NetSocket> {
  const { client, response } = await upgradeRawWebSocket(port)

  if (!response.startsWith('HTTP/1.1 101')) {
    client.destroy()
    throw new Error(`Unexpected raw WebSocket handshake: ${response}`)
  }

  return client
}

async function assertUpgradeRejectedByAuthentication(
  assert: { isTrue(value: boolean): void; equal(actual: unknown, expected: unknown): void },
  authenticate: SocketAuthenticate,
): Promise<void> {
  const httpServer = createServer()
  const socket = new SocketService()

  await socket.boot({
    httpServer,
    config: { websocket: { authenticate } },
    channelRouter: new ChannelRouter(),
    logger: new RecordingLogger(),
  })
  const port = await listen(httpServer)
  const { client, response } = await upgradeRawWebSocket(port)

  try {
    assert.isTrue(response.startsWith('HTTP/1.1 401 Unauthorized'))
    assert.equal(socket.connectionsCount, 0)
  } finally {
    client.destroy()
    await socket.close()
    await closeHttpServer(httpServer)
  }
}

function listenForEvents(client: WebSocket, event: string, received: unknown[]): void {
  client.on('message', (raw) => {
    const frame = JSON.parse(raw.toString())

    if (frame.type === 'event' && frame.event === event) {
      received.push(frame.data)
    }
  })
}

async function sendAndWaitForAck(
  client: WebSocket,
  message: Record<string, unknown>,
): Promise<Record<string, unknown>> {
  const id = randomUUID()

  return new Promise((resolve, reject) => {
    const timeout = setTimeout(() => {
      client.off('message', onMessage)
      reject(new Error(`Timed out waiting for ack ${id}`))
    }, 1000)

    function onMessage(raw: Buffer) {
      const frame = JSON.parse(raw.toString())

      if (frame.id !== id) {
        return
      }

      clearTimeout(timeout)
      client.off('message', onMessage)
      resolve(frame)
    }

    client.on('message', onMessage)
    client.send(JSON.stringify({ id, ...message }))
  })
}

/**
 * Reads a presence:update payload through the client's validator, so the test
 * fails when the server sends a frame the client would reject.
 */
function readPresence(value: unknown, channel = 'presence/general'): ClientPresenceSnapshot {
  return present(ClientPresenceSnapshot.fromTransport(value, channel))
}

function presenceFromAck(ack: Record<string, unknown>, channel = 'presence/general'): ClientPresenceSnapshot {
  return readPresence(isRecord(ack.data) ? ack.data.presenceData : undefined, channel)
}

async function waitForFrame(
  client: WebSocket,
  predicate: (frame: Record<string, unknown>) => boolean,
  timeout = 1000,
): Promise<Record<string, unknown>> {
  return new Promise((resolve, reject) => {
    const timeoutId = setTimeout(() => {
      client.off('message', onMessage)
      reject(new Error('Timed out waiting for frame'))
    }, timeout)

    function onMessage(raw: Buffer) {
      const frame = JSON.parse(raw.toString())

      if (!predicate(frame)) {
        return
      }

      clearTimeout(timeoutId)
      client.off('message', onMessage)
      resolve(frame)
    }

    client.on('message', onMessage)
  })
}

async function waitForClose(client: WebSocket, timeout = 1000): Promise<{ code: number; reason: string }> {
  return new Promise((resolve, reject) => {
    const timeoutId = setTimeout(() => {
      client.off('close', onClose)
      reject(new Error('Timed out waiting for socket close'))
    }, timeout)

    function onClose(code: number, reason: Buffer) {
      clearTimeout(timeoutId)
      client.off('close', onClose)
      resolve({ code, reason: reason.toString() })
    }

    client.on('close', onClose)
  })
}

function setBufferedAmount(connection: WebSocket, bufferedAmount: number): void {
  Object.defineProperty(connection, 'bufferedAmount', {
    value: bufferedAmount,
    configurable: true,
  })
}

function collectBroadcastTraces() {
  const messages: SocketBroadcastMessage[] = []

  const handler: TracingChannelSubscribers<SocketBroadcastMessage> = {
    start() {},
    end(message) {
      messages.push({ ...message })
    },
    asyncStart() {},
    asyncEnd() {},
    error() {},
  }

  broadcastChannel.subscribe(handler)

  return {
    messages,
    unsubscribe() {
      broadcastChannel.unsubscribe(handler)
    },
  }
}

function makeTransportConfig(channel = `socket:test:${randomUUID()}`): SocketTransportConfig {
  return {
    driver: memory(),
    channel,
  }
}

/**
 * Transport double that fails its disconnect, like ioredis, when a
 * publication is written while the connection quits.
 */
function makeQuittingTransport() {
  const state = { publishesDuringDisconnect: 0, disconnectStarted: Promise.withResolvers<void>() }
  let disconnecting = false
  let failDisconnect: ((error: Error) => void) | undefined

  const driver = () => {
    const transport: Transport = {
      setId() {
        return transport
      },
      onReconnect() {},
      async publish() {
        if (!disconnecting) {
          return
        }

        state.publishesDuringDisconnect += 1
        failDisconnect?.(new Error('Connection is closed.'))
        throw new Error('write EPIPE')
      },
      async subscribe() {},
      async unsubscribe() {},
      async disconnect() {
        disconnecting = true
        state.disconnectStarted.resolve()
        await new Promise<void>((resolve, reject) => {
          failDisconnect = reject
          setTimeout(resolve, 300)
        })
      },
    }

    return transport
  }

  return { state, driver }
}

test.group('socket service', () => {
  test('distinguishes explicit disconnects from service shutdown', async ({ assert }) => {
    const httpServer = createServer()
    const socket = new SocketService()
    const disconnected = Promise.withResolvers<void>()
    let connection = 0

    socket.on('connect', ({ socket: client }) => {
      connection += 1

      if (connection === 1) {
        client.disconnect()
      }

      if (connection === 2) {
        disconnected.resolve()
      }
    })

    await socket.boot({ httpServer, config: {}, channelRouter: new ChannelRouter(), logger: new RecordingLogger() })
    const port = await listen(httpServer)
    const kickedClient = await connectClient(port)

    try {
      const closed = await waitForClose(kickedClient)
      assert.deepEqual(closed, {
        code: SERVER_DISCONNECT_CODE,
        reason: 'Socket server disconnected',
      })

      const restartingClient = await connectClient(port)
      await disconnected.promise
      const restartingClientClosed = waitForClose(restartingClient)
      await socket.close()

      const restartingClientClose = await restartingClientClosed
      assert.deepEqual(restartingClientClose, {
        code: SERVICE_RESTART_CODE,
        reason: 'Socket service restarting',
      })
    } finally {
      await socket.close()
      await closeHttpServer(httpServer)
    }
  })

  test('boots idempotently without leaking upgrade listeners', async ({ assert }) => {
    const httpServer = createServer()
    const socket = new SocketService()
    const router = new ChannelRouter()
    const logger = new RecordingLogger()

    await Promise.all([
      socket.boot({ httpServer, config: {}, channelRouter: router, logger }),
      socket.boot({ httpServer, config: {}, channelRouter: router, logger }),
    ])

    assert.equal(httpServer.listenerCount('upgrade'), 1)

    await socket.close()

    assert.equal(httpServer.listenerCount('upgrade'), 0)
  })

  test('close wins a race with an in-progress boot', async ({ assert }) => {
    const startEntered = Promise.withResolvers<void>()
    const releaseStart = Promise.withResolvers<void>()

    const driver = () => {
      const transport: Transport = {
        setId() {
          return transport
        },
        onReconnect() {},
        async publish() {},
        async subscribe() {
          startEntered.resolve()
          await releaseStart.promise
        },
        async unsubscribe() {},
        async disconnect() {},
      }

      return transport
    }

    const httpServer = createServer()
    const socket = new SocketService()

    const boot = socket.boot({
      httpServer,
      config: { transport: { driver } },
      channelRouter: new ChannelRouter(),
      logger: new RecordingLogger(),
    })

    await startEntered.promise

    const close = socket.close()
    releaseStart.resolve()
    await Promise.allSettled([boot, close])

    assert.equal(socket.status, 'stopped')
    assert.equal(httpServer.listenerCount('upgrade'), 0)
    assert.equal(socket.connectionsCount, 0)
  })

  test('forces cleanup when boot does not finish before the shutdown deadline', async ({ assert }) => {
    const startEntered = Promise.withResolvers<void>()

    const driver = () => {
      const transport: Transport = {
        setId() {
          return transport
        },
        onReconnect() {},
        async publish() {},
        async subscribe() {
          startEntered.resolve()
          await new Promise(() => {})
        },
        async unsubscribe() {},
        async disconnect() {},
      }

      return transport
    }

    const httpServer = createServer()
    const socket = new SocketService()
    void socket
      .boot({
        httpServer,
        config: {
          websocket: { shutdownTimeout: 20 },
          transport: { driver },
        },
        channelRouter: new ChannelRouter(),
        logger: new RecordingLogger(),
      })
      .catch(() => {})
    await startEntered.promise

    await mustResolve(socket.close())
    await mustResolve(
      socket.boot({ httpServer, config: {}, channelRouter: new ChannelRouter(), logger: new RecordingLogger() }),
    )

    assert.equal(socket.status, 'ready')
    assert.equal(httpServer.listenerCount('upgrade'), 1)
    await socket.close()
    await closeHttpServer(httpServer)
  })

  test('closes a stale transport that finishes booting after forced shutdown', async ({ assert }) => {
    const startEntered = Promise.withResolvers<void>()
    const releaseStart = Promise.withResolvers<void>()
    let transportActive = false
    let disconnectCalls = 0

    const driver = () => {
      const transport: Transport = {
        setId() {
          return transport
        },
        onReconnect() {},
        async publish() {},
        async subscribe() {
          startEntered.resolve()
          await releaseStart.promise
          transportActive = true
        },
        async unsubscribe() {},
        async disconnect() {
          transportActive = false
          disconnectCalls += 1
        },
      }

      return transport
    }

    const httpServer = createServer()
    const socket = new SocketService()

    const staleBoot = socket
      .boot({
        httpServer,
        config: {
          websocket: { shutdownTimeout: 20 },
          transport: { driver },
        },
        channelRouter: new ChannelRouter(),
        logger: new RecordingLogger(),
      })
      .catch(() => {})

    await startEntered.promise

    await socket.close()
    await socket.boot({ httpServer, config: {}, channelRouter: new ChannelRouter(), logger: new RecordingLogger() })
    releaseStart.resolve()
    await staleBoot

    try {
      assert.isFalse(transportActive)
      assert.equal(disconnectCalls, 2)
      assert.equal(socket.status, 'ready')
      assert.equal(httpServer.listenerCount('upgrade'), 1)
    } finally {
      await socket.close()
      await closeHttpServer(httpServer)
    }
  })

  test('requires a failed live runtime to close before rebooting', async ({ assert }) => {
    const httpServer = createServer()
    const socket = new SocketService()
    const router = new ChannelRouter()
    const logger = new RecordingLogger()
    await socket.boot({ httpServer, config: {}, channelRouter: router, logger })
    const server = socket.server

    socket.markFailed(new Error('Runtime failed'))

    assert.equal(socket.status, 'failed')
    assert.strictEqual(socket.server, server)
    await assert.rejects(
      () => socket.boot({ httpServer, config: {}, channelRouter: router, logger }),
      'Socket service must be closed before rebooting',
    )
    assert.equal(httpServer.listenerCount('upgrade'), 1)

    await socket.close()
    await socket.boot({ httpServer, config: {}, channelRouter: router, logger })
    assert.equal(socket.status, 'ready')
    assert.equal(httpServer.listenerCount('upgrade'), 1)

    await socket.close()
    await closeHttpServer(httpServer)
  })

  test('keeps close failures idempotent and allows reboot after cleanup', async ({ assert }) => {
    const driver = () => {
      const transport: Transport = {
        setId() {
          return transport
        },
        onReconnect() {},
        async publish() {},
        async subscribe() {},
        async unsubscribe() {},
        async disconnect() {
          throw new Error('Transport close failed')
        },
      }

      return transport
    }

    const httpServer = createServer()
    const socket = new SocketService()
    await socket.boot({
      httpServer,
      config: { transport: { driver } },
      channelRouter: new ChannelRouter(),
      logger: new RecordingLogger(),
    })

    const close = socket.close()
    await assert.rejects(() => close, 'Transport close failed')
    await assert.rejects(() => socket.close(), 'Transport close failed')
    assert.equal(socket.status, 'failed')
    assert.equal(socket.health().lastError, 'Transport close failed')
    assert.equal(httpServer.listenerCount('upgrade'), 0)

    await socket.boot({ httpServer, config: {}, channelRouter: new ChannelRouter(), logger: new RecordingLogger() })
    assert.equal(socket.status, 'ready')
    await socket.close()
    await closeHttpServer(httpServer)
  })

  test('resolves close before the service boots', async ({ assert }) => {
    const socket = new SocketService()

    await mustResolve(socket.close())

    assert.equal(socket.connectionsCount, 0)
  })

  test('resolves close after the service has already closed', async ({ assert }) => {
    const httpServer = createServer()
    const socket = new SocketService()

    await socket.boot({ httpServer, config: {}, channelRouter: new ChannelRouter(), logger: new RecordingLogger() })

    await mustResolve(socket.close())
    await mustResolve(socket.close())

    assert.equal(socket.connectionsCount, 0)
    await closeHttpServer(httpServer)
  })

  test('forces a peer closed when it ignores the going-away handshake', async ({ assert }) => {
    const httpServer = createServer()
    const socket = new SocketService()

    await socket.boot({ httpServer, config: {}, channelRouter: new ChannelRouter(), logger: new RecordingLogger() })
    const port = await listen(httpServer)
    const client = await connectRawWebSocket(port)
    const closeFrame = Promise.withResolvers<Buffer>()
    const clientClosed = Promise.withResolvers<void>()
    client.once('data', (chunk) => closeFrame.resolve(Buffer.from(chunk)))
    client.once('close', () => clientClosed.resolve())

    try {
      await mustResolve(socket.closeWebSockets())
      const frame = await closeFrame.promise
      await clientClosed.promise

      assert.equal(frame[0], 0x88)
      assert.equal(frame.readUInt16BE(2), 1001)
      assert.isTrue(client.destroyed)
      assert.isFalse(socket.ready)
      assert.equal(socket.connectionsCount, 0)
      await mustResolve(socket.close())
    } finally {
      client.destroy()
      await socket.close()
      await closeHttpServer(httpServer)
    }
  })

  test('rejects an upgrade whose authentication finishes during shutdown', async ({ assert }) => {
    let releaseAuthentication!: () => void
    let markAuthenticationStarted!: () => void

    const authenticationStarted = new Promise<void>((resolve) => {
      markAuthenticationStarted = resolve
    })

    const authenticationBlocked = new Promise<void>((resolve) => {
      releaseAuthentication = resolve
    })

    const httpServer = createServer()
    const socket = new SocketService()

    await socket.boot({
      httpServer,
      config: {
        websocket: {
          async authenticate() {
            markAuthenticationStarted()
            await authenticationBlocked

            return { id: 'user-1' }
          },
        },
      },
      channelRouter: new ChannelRouter(),
      logger: new RecordingLogger(),
    })
    const port = await listen(httpServer)
    const client = new WebSocket(`ws://127.0.0.1:${port}/socket`)

    const statusCode = new Promise<number | undefined>((resolve, reject) => {
      client.once('unexpected-response', (_request, response) => {
        response.resume()
        resolve(response.statusCode)
      })
      client.once('open', () => reject(new Error('WebSocket unexpectedly connected')))
      client.once('error', () => {})
    })

    try {
      await authenticationStarted
      const closing = socket.close()
      releaseAuthentication()

      const upgradeStatus = await statusCode
      assert.notEqual(upgradeStatus, 101)
      await mustResolve(closing)
      assert.equal(socket.connectionsCount, 0)
    } finally {
      releaseAuthentication()
      client.terminate()
      await socket.close()
      await closeHttpServer(httpServer)
    }
  }).timeout(10_000)

  test('finalizes presence subscriptions before close resolves', async ({ assert }) => {
    class PresenceChannel extends BaseChannel {
      static pattern = 'presence/:roomId'
      static options = { presence: true }
      static leaveCount = 0
      static memberLeaveCount = 0

      getPresenceInfo() {
        return { id: 'user-1', data: { name: 'Ada' } }
      }

      async onMemberLeave() {
        await sleep(10)
        PresenceChannel.memberLeaveCount += 1
      }

      async onLeave() {
        await sleep(10)
        PresenceChannel.leaveCount += 1
      }
    }

    const httpServer = createServer()
    const socket = new SocketService()
    const presence = new PresenceManager()
    const router = new ChannelRouter()
    router.register(PresenceChannel)
    socket.setPresenceManager(presence)

    await socket.boot({ httpServer, config: {}, channelRouter: router, logger: new RecordingLogger() })
    const port = await listen(httpServer)
    const client = await connectClient(port)

    try {
      await sendAndWaitForAck(client, {
        type: 'subscribe',
        channel: 'presence/general',
      })

      await socket.close()

      assert.equal(PresenceChannel.memberLeaveCount, 1)
      assert.equal(PresenceChannel.leaveCount, 1)
      const count = await presence.count('presence/general')
      assert.equal(count, 0)
    } finally {
      client.terminate()
      await socket.close()
      await closeHttpServer(httpServer)
    }
  })

  test('waits for in-flight subscriptions before finalizing sockets', async ({ assert }) => {
    let releaseJoin!: () => void
    let markJoinStarted!: () => void

    const joinStarted = new Promise<void>((resolve) => {
      markJoinStarted = resolve
    })

    const joinBlocked = new Promise<void>((resolve) => {
      releaseJoin = resolve
    })

    class SlowPresenceChannel extends BaseChannel {
      static pattern = 'slow-presence/:roomId'
      static options = { presence: true }
      static leaveCount = 0

      getPresenceInfo() {
        return { id: 'user-1', data: { name: 'Ada' } }
      }

      async onJoin() {
        markJoinStarted()
        await joinBlocked
      }

      async onLeave() {
        SlowPresenceChannel.leaveCount += 1
      }
    }

    const httpServer = createServer()
    const socket = new SocketService()
    const presence = new PresenceManager()
    const router = new ChannelRouter()
    router.register(SlowPresenceChannel)
    socket.setPresenceManager(presence)

    await socket.boot({ httpServer, config: {}, channelRouter: router, logger: new RecordingLogger() })
    const port = await listen(httpServer)
    const client = await connectClient(port)

    try {
      void sendAndWaitForAck(client, {
        type: 'subscribe',
        channel: 'slow-presence/general',
      }).catch(() => {})
      await joinStarted

      let closed = false

      const closing = socket.close().then(() => {
        closed = true
      })

      await sleep(20)
      assert.isFalse(closed)

      releaseJoin()
      await closing

      assert.equal(SlowPresenceChannel.leaveCount, 1)
      const count = await presence.count('slow-presence/general')
      assert.equal(count, 0)
    } finally {
      releaseJoin()
      client.terminate()
      await socket.close()
      await closeHttpServer(httpServer)
    }
  })

  test('forces socket cleanup when shutdown finalizers exceed their deadline', async ({ assert }) => {
    const handlerStarted = Promise.withResolvers<void>()

    class HangingChannel extends BaseChannel {
      static pattern = 'hanging/:roomId'

      @onMessage('hang')
      async hang() {
        handlerStarted.resolve()
        await new Promise(() => {})
      }
    }

    const httpServer = createServer()
    const socket = new SocketService()
    const router = new ChannelRouter()
    router.register(HangingChannel)
    await socket.boot({
      httpServer,
      config: { websocket: { shutdownTimeout: 20 } },
      channelRouter: router,
      logger: new RecordingLogger(),
    })
    const port = await listen(httpServer)
    const client = await connectClient(port)

    try {
      await sendAndWaitForAck(client, { type: 'subscribe', channel: 'hanging/general' })
      client.send(
        JSON.stringify({
          id: 'hanging-handler',
          type: 'message',
          channel: 'hanging/general',
          event: 'hang',
        }),
      )
      await handlerStarted.promise

      await mustResolve(socket.close())

      assert.equal(socket.status, 'stopped')
      assert.equal(socket.connectionsCount, 0)
      assert.equal(socket.health().channels, 0)
      assert.equal(httpServer.listenerCount('upgrade'), 0)
    } finally {
      client.terminate()
      await closeHttpServer(httpServer)
    }
  })

  test('releases a disconnected socket whose message handler never settles', async ({ assert }) => {
    const handlerStarted = Promise.withResolvers<void>()

    class HangingPresenceChannel extends BaseChannel {
      static pattern = 'hanging-presence/:roomId'
      static options = { presence: true }

      getPresenceInfo() {
        return { id: 'user-1', data: {} }
      }

      @onMessage('hang')
      async hang() {
        handlerStarted.resolve()
        await new Promise(() => {})
      }
    }

    const httpServer = createServer()
    const socket = new SocketService()
    const presence = new PresenceManager()
    const router = new ChannelRouter()
    const disconnected: string[] = []
    router.register(HangingPresenceChannel)
    socket.setPresenceManager(presence)
    socket.on('disconnect', ({ socket: disconnectedSocket }) => {
      disconnected.push(disconnectedSocket.id)
    })

    // Bounds the close() in finally, which waits for the hung handler.
    await socket.boot({
      httpServer,
      config: { websocket: { shutdownTimeout: 100 } },
      channelRouter: router,
      logger: new RecordingLogger(),
    })
    const port = await listen(httpServer)
    const client = await connectClient(port)

    try {
      await sendAndWaitForAck(client, { type: 'subscribe', channel: 'hanging-presence/general' })
      client.send(JSON.stringify({ type: 'message', channel: 'hanging-presence/general', event: 'hang' }))
      await handlerStarted.promise
      client.terminate()

      await waitFor(() => disconnected.length === 1, 1000)

      assert.equal(socket.connectionsCount, 0)
      assert.equal(socket.health().connections, 0)
      assert.equal(socket.health().channels, 0)
      const count = await presence.count('hanging-presence/general')
      assert.equal(count, 0)
    } finally {
      client.terminate()
      await socket.close()
      await closeHttpServer(httpServer)
    }
  })

  test('retains no closed socket whose message handler never settles', async ({ assert }) => {
    class HangingChannel extends BaseChannel {
      static pattern = 'chat/:roomId'

      @onMessage('hang')
      async hang() {
        await new Promise(() => {})
      }
    }

    const httpServer = createServer()
    const socket = new SocketService()
    const router = new ChannelRouter()
    const closedSockets: WeakRef<object>[] = []
    let disconnects = 0
    router.register(HangingChannel)
    socket.on('connect', ({ socket: connected }) => {
      closedSockets.push(new WeakRef(connected))
    })
    socket.on('disconnect', () => {
      disconnects++
    })
    await socket.boot({
      httpServer,
      config: { websocket: { shutdownTimeout: 20 } },
      channelRouter: router,
      logger: new RecordingLogger(),
    })
    const port = await listen(httpServer)

    try {
      for (let i = 0; i < 10; i++) {
        const client = await connectClient(port)
        await sendAndWaitForAck(client, { type: 'subscribe', channel: 'chat/a' })
        client.send(JSON.stringify({ type: 'message', channel: 'chat/a', event: 'hang' }))
        await sleep(5)
        client.terminate()
      }

      await waitFor(() => disconnects === 10)
      await collectGarbage()

      assert.equal(closedSockets.filter((ref) => ref.deref()).length, 0)
    } finally {
      await socket.close()
      await closeHttpServer(httpServer)
    }
  })

  test('runs no queued work for a closed socket', async ({ assert }) => {
    const events: string[] = []

    class ChatChannel extends BaseChannel {
      static pattern = 'chat/:roomId'

      async onJoin(_socket: unknown, roomId: string) {
        events.push(`join:chat/${roomId}`)
      }

      async onLeave(_socket: unknown, roomId: string) {
        events.push(`leave:chat/${roomId}`)
      }

      @onMessage('sleep')
      async sleep() {
        await sleep(300)
      }
    }

    class RoomChannel extends BaseChannel {
      static pattern = 'presence/:roomId'
      static options = { presence: true }

      getPresenceInfo(socket: { id: string }) {
        return { id: socket.id, data: {} }
      }

      async onMemberJoin() {
        events.push('memberJoin')
      }

      async onJoin(_socket: unknown, roomId: string) {
        events.push(`join:presence/${roomId}`)
      }
    }

    const httpServer = createServer()
    const socket = new SocketService()
    const router = new ChannelRouter()
    router.register(ChatChannel)
    router.register(RoomChannel)
    socket.setPresenceManager(new PresenceManager())
    socket.on('subscribe', ({ channel }) => {
      events.push(`subscribe:${channel}`)
    })
    socket.on('disconnect', () => {
      events.push('disconnect')
    })

    await socket.boot({ httpServer, config: {}, channelRouter: router, logger: new RecordingLogger() })
    const port = await listen(httpServer)
    const client = await connectClient(port)

    try {
      await sendAndWaitForAck(client, { type: 'subscribe', channel: 'chat/a' })
      client.send(JSON.stringify({ type: 'message', channel: 'chat/a', event: 'sleep' }))
      client.send(JSON.stringify({ id: 'p', type: 'subscribe', channel: 'presence/a' }))
      client.send(JSON.stringify({ id: 'c', type: 'subscribe', channel: 'chat/a2' }))
      await sleep(20)
      client.terminate()

      await waitFor(() => events.includes('disconnect'), 100)
      await sleep(400)

      assert.deepEqual(events, ['join:chat/a', 'subscribe:chat/a', 'disconnect', 'leave:chat/a'])
    } finally {
      client.terminate()
      await socket.close()
      await closeHttpServer(httpServer)
    }
  })

  test('announces presence leave for a socket whose handler never settles', async ({ assert }) => {
    const memberLeaves: string[] = []

    class RoomChannel extends BaseChannel {
      static pattern = 'presence/:roomId'
      static options = { presence: true }

      getPresenceInfo(socket: { id: string }) {
        return { id: socket.id, data: {} }
      }

      async onMemberLeave(_socket: unknown, member: { id: string }) {
        memberLeaves.push(member.id)
      }
    }

    class HangingChannel extends BaseChannel {
      static pattern = 'chat/:roomId'

      @onMessage('hang')
      async hang() {
        await new Promise(() => {})
      }
    }

    const httpServer = createServer()
    const socket = new SocketService()
    const router = new ChannelRouter()
    const connectedIds: string[] = []
    router.register(RoomChannel)
    router.register(HangingChannel)
    socket.setPresenceManager(new PresenceManager())
    socket.on('connect', ({ socket: connected }) => {
      connectedIds.push(connected.id)
    })

    // Bounds the close() in finally, which waits for the hung handler.
    await socket.boot({
      httpServer,
      config: { websocket: { shutdownTimeout: 100 } },
      channelRouter: router,
      logger: new RecordingLogger(),
    })
    const port = await listen(httpServer)
    const observer = await connectClient(port)
    const ghost = await connectClient(port)
    const updates: string[][] = []
    observer.on('message', (raw) => {
      const frame = JSON.parse(raw.toString())

      if (frame.type === 'event' && frame.event === 'presence:update') {
        updates.push(frame.data.users.map((user: { id: string }) => user.id))
      }
    })

    try {
      await waitFor(() => connectedIds.length === 2)
      const [observerId, ghostId] = connectedIds
      await sendAndWaitForAck(observer, { type: 'subscribe', channel: 'presence/c' })
      await sendAndWaitForAck(ghost, { type: 'subscribe', channel: 'presence/c' })
      await sendAndWaitForAck(ghost, { type: 'subscribe', channel: 'chat/c' })
      ghost.send(JSON.stringify({ type: 'message', channel: 'chat/c', event: 'hang' }))
      await sleep(20)
      ghost.terminate()

      await waitFor(() => memberLeaves.length > 0, 1000)
      await sleep(50)

      assert.deepEqual(memberLeaves, [ghostId])
      assert.deepEqual(updates.at(-1), [observerId])
    } finally {
      observer.terminate()
      ghost.terminate()
      await socket.close()
      await closeHttpServer(httpServer)
    }
  })

  test('does not store a subscription whose socket closed during its middleware', async ({ assert }) => {
    const events: string[] = []
    const middlewareStarted = Promise.withResolvers<void>()
    const releaseMiddleware = Promise.withResolvers<void>()

    class SlowChannel extends BaseChannel {
      static pattern = 'slow/:roomId'
      static middlewares = [
        async (_ctx: unknown, next: () => Promise<void>) => {
          middlewareStarted.resolve()
          await releaseMiddleware.promise
          await next()
        },
      ]

      async onJoin() {
        events.push('join')
      }
    }

    const httpServer = createServer()
    const socket = new SocketService()
    const router = new ChannelRouter()
    router.register(SlowChannel)
    socket.on('subscribe', () => {
      events.push('subscribe')
    })
    socket.on('disconnect', () => {
      events.push('disconnect')
    })
    await socket.boot({ httpServer, config: {}, channelRouter: router, logger: new RecordingLogger() })
    const clientPort = await listen(httpServer)
    const client = await connectClient(clientPort)

    try {
      client.send(JSON.stringify({ id: 'join', type: 'subscribe', channel: 'slow/a' }))
      await middlewareStarted.promise
      client.terminate()
      await waitFor(() => events.includes('disconnect'), 1000)
      releaseMiddleware.resolve()
      await sleep(50)

      assert.deepEqual(events, ['disconnect'])
      assert.equal(socket.health().channels, 0)
    } finally {
      releaseMiddleware.resolve()
      await socket.close()
      await closeHttpServer(httpServer)
    }
  })

  test('pairs join hooks that finish after their socket closed', async ({ assert }) => {
    const events: string[] = []
    const joinStarted = Promise.withResolvers<void>()
    const releaseJoin = Promise.withResolvers<void>()

    class RoomChannel extends BaseChannel {
      static pattern = 'presence/:roomId'
      static options = { presence: true }

      getPresenceInfo() {
        return { id: 'ghost', data: {} }
      }

      async onMemberJoin(_socket: unknown, member: { id: string }) {
        events.push(`memberJoin:${member.id}`)
      }

      async onMemberLeave(_socket: unknown, member: { id: string }) {
        events.push(`memberLeave:${member.id}`)
      }

      async onJoin() {
        events.push('join')
        joinStarted.resolve()
        await releaseJoin.promise
        events.push('join:done')
      }

      async onLeave() {
        events.push('leave')
      }
    }

    const httpServer = createServer()
    const socket = new SocketService()
    const presence = new PresenceManager()
    const router = new ChannelRouter()
    router.register(RoomChannel)
    socket.setPresenceManager(presence)
    socket.on('disconnect', () => {
      events.push('disconnect')
    })

    await socket.boot({ httpServer, config: {}, channelRouter: router, logger: new RecordingLogger() })
    const port = await listen(httpServer)
    const ghost = await connectClient(port)

    try {
      ghost.send(JSON.stringify({ id: 'join', type: 'subscribe', channel: 'presence/a' }))
      await joinStarted.promise
      ghost.terminate()
      await waitFor(() => events.includes('disconnect'), 1000)

      releaseJoin.resolve()
      await waitFor(() => events.includes('leave'), 1000)

      // onMemberLeave follows onMemberJoin at release; onLeave waits for onJoin.
      assert.deepEqual(events, ['memberJoin:ghost', 'join', 'disconnect', 'memberLeave:ghost', 'join:done', 'leave'])
      const count = await presence.count('presence/a')
      assert.equal(count, 0)
      assert.equal(socket.health().channels, 0)
    } finally {
      releaseJoin.resolve()
      ghost.terminate()
      await socket.close()
      await closeHttpServer(httpServer)
    }
  })

  test('drops the presence of a closed socket whose onJoin never settles', async ({ assert }) => {
    const joinStarted = Promise.withResolvers<void>()

    class RoomChannel extends BaseChannel {
      static pattern = 'presence/:roomId'
      static options = { presence: true }

      getPresenceInfo(socket: { id: string }) {
        return { id: socket.id, data: {} }
      }

      async onJoin() {
        joinStarted.resolve()
        await new Promise(() => {})
      }
    }

    const httpServer = createServer()
    const socket = new SocketService()
    const router = new ChannelRouter()
    const presence = new PresenceManager()
    router.register(RoomChannel)
    socket.setPresenceManager(presence)

    // Bounds the close() in finally, which waits for the hung handler.
    await socket.boot({
      httpServer,
      config: { websocket: { shutdownTimeout: 100 } },
      channelRouter: router,
      logger: new RecordingLogger(),
    })
    const port = await listen(httpServer)
    const ghost = await connectClient(port)

    try {
      ghost.send(JSON.stringify({ id: 'join', type: 'subscribe', channel: 'presence/n18' }))
      await joinStarted.promise
      const snapshot = await presence.snapshot('presence/n18')
      assert.equal(snapshot.count, 1)

      ghost.terminate()
      await waitFor(() => socket.connectionsCount === 0, 1000)
      await sleep(20)

      const secondSnapshot = await presence.snapshot('presence/n18')
      assert.equal(secondSnapshot.count, 0)
    } finally {
      ghost.terminate()
      await socket.close()
      await closeHttpServer(httpServer)
    }
  })

  test('announces the leave of a stuck member to other instances on shutdown', async ({ assert }) => {
    const handlerStarted = Promise.withResolvers<void>()
    const memberLeaves: string[] = []

    class RoomChannel extends BaseChannel {
      static pattern = 'presence/:roomId'
      static options = { presence: true }

      getPresenceInfo(socket: { id: string }) {
        return { id: socket.id, data: {} }
      }

      async onMemberLeave(_socket: unknown, member: { id: string }) {
        memberLeaves.push(member.id)
      }
    }

    class HangingChannel extends BaseChannel {
      static pattern = 'chat/:roomId'

      @onMessage('hang')
      async hang() {
        handlerStarted.resolve()
        await new Promise(() => {})
      }
    }

    const transport = { ...makeTransportConfig(), presenceTimeout: 20 }
    const localHttpServer = createServer()
    const remoteHttpServer = createServer()
    const local = new SocketService()
    const remote = new SocketService()
    const localRouter = new ChannelRouter()
    const remoteRouter = new ChannelRouter()
    const connectedIds: string[] = []
    localRouter.register(RoomChannel)
    remoteRouter.register(RoomChannel)
    remoteRouter.register(HangingChannel)
    local.setPresenceManager(new PresenceManager())
    remote.setPresenceManager(new PresenceManager())
    local.on('connect', ({ socket: connected }) => {
      connectedIds.push(connected.id)
    })
    remote.on('connect', ({ socket: connected }) => {
      connectedIds.push(connected.id)
    })

    await local.boot({
      httpServer: localHttpServer,
      config: { transport },
      channelRouter: localRouter,
      logger: new RecordingLogger(),
    })
    await remote.boot({
      httpServer: remoteHttpServer,
      config: { transport, websocket: { shutdownTimeout: 300 } },
      channelRouter: remoteRouter,
      logger: new RecordingLogger(),
    })
    const observerPort = await listen(localHttpServer)
    const observer = await connectClient(observerPort)
    await waitFor(() => connectedIds.length === 1)
    const stuckPort = await listen(remoteHttpServer)
    const stuck = await connectClient(stuckPort)
    await waitFor(() => connectedIds.length === 2)
    const [observerId, stuckId] = connectedIds
    const updates: string[][] = []
    observer.on('message', (raw) => {
      const frame = JSON.parse(raw.toString())

      if (frame.type === 'event' && frame.event === 'presence:update') {
        updates.push(frame.data.users.map((user: { id: string }) => user.id))
      }
    })

    try {
      await sendAndWaitForAck(observer, { type: 'subscribe', channel: 'presence/o3' })
      await sendAndWaitForAck(stuck, { type: 'subscribe', channel: 'presence/o3' })
      await sendAndWaitForAck(stuck, { type: 'subscribe', channel: 'chat/o3' })
      await waitFor(() => updates.at(-1)?.includes(stuckId) === true)
      stuck.send(JSON.stringify({ type: 'message', channel: 'chat/o3', event: 'hang' }))
      await handlerStarted.promise

      await remote.close()
      await sleep(50)

      assert.deepEqual(memberLeaves, [stuckId])
      assert.deepEqual(updates.at(-1), [observerId])
    } finally {
      observer.terminate()
      stuck.terminate()
      await local.close()
      await remote.close()
      await closeHttpServer(localHttpServer)
      await closeHttpServer(remoteHttpServer)
    }
  }).timeout(10_000)

  test('waits for leave hooks of sockets that closed before shutdown', async ({ assert }) => {
    const { state, driver } = makeQuittingTransport()
    const leaveStarted = Promise.withResolvers<void>()
    const releaseLeave = Promise.withResolvers<void>()
    const events: string[] = []
    void state.disconnectStarted.promise.then(() => events.push('transport:disconnect'))

    class RoomChannel extends BaseChannel<unknown, { 'room:member_left': { id: string } }> {
      static pattern = 'presence/:roomId'
      static options = { presence: true }

      getPresenceInfo(socket: { id: string }) {
        return { id: socket.id, data: {} }
      }

      async onMemberLeave(_socket: unknown, member: { id: string }) {
        leaveStarted.resolve()
        await releaseLeave.promise
        this.broadcast('room:member_left', member)
        events.push('memberLeave:done')
      }
    }

    const httpServer = createServer()
    const socket = new SocketService()
    const router = new ChannelRouter()
    router.register(RoomChannel)
    socket.setPresenceManager(new PresenceManager())
    await socket.boot({
      httpServer,
      config: { transport: { driver, presenceTimeout: 20 } },
      channelRouter: router,
      logger: new RecordingLogger(),
    })
    const clientPort = await listen(httpServer)
    const client = await connectClient(clientPort)

    try {
      await sendAndWaitForAck(client, { type: 'subscribe', channel: 'presence/a' })
      client.terminate()
      await leaveStarted.promise

      // The hook is held until close() is under way, so close() must wait for it.
      const closing = socket.close()
      await new Promise<void>((resolve) => setImmediate(resolve))
      releaseLeave.resolve()
      await closing

      assert.deepEqual(events, ['memberLeave:done', 'transport:disconnect'])
      assert.equal(state.publishesDuringDisconnect, 0)
    } finally {
      client.terminate()
      await socket.close().catch(() => {})
      await closeHttpServer(httpServer)
    }
  })

  test('runs onMemberLeave once when sockets of one member close together', async ({ assert }) => {
    const hooks: string[] = []

    class RoomChannel extends BaseChannel {
      static pattern = 'presence/:roomId'
      static options = { presence: true }

      getPresenceInfo() {
        return { id: 'alice', data: {} }
      }

      async onMemberLeave(_socket: unknown, member: { id: string }) {
        hooks.push(`memberLeave:${member.id}`)
      }

      async onLeave() {
        hooks.push('leave')
      }
    }

    const httpServer = createServer()
    const socket = new SocketService()
    const router = new ChannelRouter()
    router.register(RoomChannel)
    socket.setPresenceManager(new PresenceManager())
    await socket.boot({ httpServer, config: {}, channelRouter: router, logger: new RecordingLogger() })
    const port = await listen(httpServer)
    const firstTab = await connectClient(port)
    const secondTab = await connectClient(port)

    try {
      await sendAndWaitForAck(firstTab, { type: 'subscribe', channel: 'presence/a' })
      await sendAndWaitForAck(secondTab, { type: 'subscribe', channel: 'presence/a' })

      await socket.close()

      assert.deepEqual(hooks.sort(), ['leave', 'leave', 'memberLeave:alice'])
    } finally {
      firstTab.terminate()
      secondTab.terminate()
      await socket.close()
      await closeHttpServer(httpServer)
    }
  })

  test('runs onMemberLeave once when the {held} tab of one member closes during its join')
    .with([{ held: 'first' as const }, { held: 'second' as const }])
    .run(async ({ assert }, { held }) => {
      const joinStarted = Promise.withResolvers<void>()
      const releaseJoin = Promise.withResolvers<void>()
      const heldJoin = held === 'first' ? 1 : 2
      const hooks: string[] = []
      let joins = 0

      class RoomChannel extends BaseChannel {
        static pattern = 'presence/:roomId'
        static options = { presence: true }

        getPresenceInfo() {
          return { id: 'alice', data: {} }
        }

        async onJoin() {
          if (++joins !== heldJoin) {
            return
          }

          joinStarted.resolve()
          await releaseJoin.promise
        }

        async onMemberLeave(_socket: unknown, member: { id: string }) {
          hooks.push(`memberLeave:${member.id}`)
        }

        async onLeave() {
          hooks.push('leave')
        }
      }

      const httpServer = createServer()
      const socket = new SocketService()
      const router = new ChannelRouter()
      let disconnects = 0
      router.register(RoomChannel)
      socket.setPresenceManager(new PresenceManager())
      socket.on('disconnect', () => {
        disconnects++
      })
      await socket.boot({ httpServer, config: {}, channelRouter: router, logger: new RecordingLogger() })
      const port = await listen(httpServer)
      const firstTab = await connectClient(port)
      const secondTab = await connectClient(port)
      const subscribe = { type: 'subscribe', channel: 'presence/a' }

      try {
        if (held === 'first') {
          firstTab.send(JSON.stringify(subscribe))
          await joinStarted.promise
          await sendAndWaitForAck(secondTab, subscribe)
        } else {
          await sendAndWaitForAck(firstTab, subscribe)
          secondTab.send(JSON.stringify(subscribe))
          await joinStarted.promise
        }

        // The first tab is released first, so it never holds the member's last local socket.
        firstTab.terminate()
        await waitFor(() => disconnects === 1)
        secondTab.terminate()
        await waitFor(() => disconnects === 2)
        releaseJoin.resolve()
        await waitFor(() => hooks.filter((hook) => hook === 'leave').length === 2)

        assert.deepEqual(hooks.sort(), ['leave', 'leave', 'memberLeave:alice'])
      } finally {
        releaseJoin.resolve()
        firstTab.terminate()
        secondTab.terminate()
        await socket.close()
        await closeHttpServer(httpServer)
      }
    })

  test('pairs member hooks when a member reconnects while its first join is running', async ({ assert }) => {
    const joinStarted = Promise.withResolvers<void>()
    const releaseJoin = Promise.withResolvers<void>()
    const hooks: string[] = []
    const connectedIds: string[] = []
    let blockJoin = true

    class RoomChannel extends BaseChannel<unknown, { 'member:joined': { id: string }; 'member:left': { id: string } }> {
      static pattern = 'presence/:roomId'
      static options = { presence: true }

      getPresenceInfo(socket: { id: string }) {
        return { id: socket.id === connectedIds[0] ? 'observer' : 'x', data: {} }
      }

      async onMemberJoin(_socket: unknown, member: { id: string }) {
        hooks.push(`joined:${member.id}`)
        this.broadcast('member:joined', member)
      }

      async onMemberLeave(_socket: unknown, member: { id: string }) {
        hooks.push(`left:${member.id}`)
        this.broadcast('member:left', member)
      }

      async onJoin(socket: { id: string }) {
        if (socket.id === connectedIds[0] || !blockJoin) {
          return
        }

        blockJoin = false
        joinStarted.resolve()
        await releaseJoin.promise
      }
    }

    const httpServer = createServer()
    const socket = new SocketService()
    const router = new ChannelRouter()
    router.register(RoomChannel)
    socket.setPresenceManager(new PresenceManager())
    socket.on('connect', ({ socket: connected }) => {
      connectedIds.push(connected.id)
    })
    await socket.boot({ httpServer, config: {}, channelRouter: router, logger: new RecordingLogger() })
    const port = await listen(httpServer)
    const observer = await connectClient(port)
    await waitFor(() => connectedIds.length === 1)
    const memberEvents: string[] = []
    observer.on('message', (raw) => {
      const frame = JSON.parse(raw.toString())

      if (frame.type === 'event' && frame.event.startsWith('member:')) {
        memberEvents.push(`${frame.event}:${frame.data.id}`)
      }
    })
    await sendAndWaitForAck(observer, { type: 'subscribe', channel: 'presence/a' })
    const firstTab = await connectClient(port)
    let secondTab: WebSocket | undefined

    try {
      firstTab.send(JSON.stringify({ type: 'subscribe', channel: 'presence/a' }))
      await joinStarted.promise
      firstTab.terminate()
      await waitFor(() => socket.connectionsCount === 1)

      secondTab = await connectClient(port)
      await sendAndWaitForAck(secondTab, { type: 'subscribe', channel: 'presence/a' })
      releaseJoin.resolve()
      await sleep(50)

      assert.deepEqual(hooks, ['joined:observer', 'joined:x', 'left:x', 'joined:x'])
      assert.deepEqual(memberEvents, ['member:joined:x', 'member:left:x', 'member:joined:x'])
    } finally {
      releaseJoin.resolve()
      firstTab.terminate()
      secondTab?.terminate()
      observer.terminate()
      await socket.close()
      await closeHttpServer(httpServer)
    }
  })

  test('updates peers at once when a member leaves while its onMemberJoin is running', async ({ assert }) => {
    const memberJoinStarted = Promise.withResolvers<void>()
    const releaseMemberJoin = Promise.withResolvers<void>()
    const hooks: string[] = []
    const connectedIds: string[] = []
    const memberIds = ['observer', 'm2', 'm3']

    class RoomChannel extends BaseChannel {
      static pattern = 'presence/:roomId'
      static options = { presence: true }

      getPresenceInfo(socket: { id: string }) {
        return { id: memberIds[connectedIds.indexOf(socket.id)], data: {} }
      }

      async onMemberJoin(_socket: unknown, member: { id: string }) {
        if (member.id !== 'm2') {
          return
        }

        memberJoinStarted.resolve()
        await releaseMemberJoin.promise
      }

      async onMemberLeave(_socket: unknown, member: { id: string }) {
        hooks.push(`left:${member.id}`)
      }
    }

    const httpServer = createServer()
    const socket = new SocketService()
    const router = new ChannelRouter()
    router.register(RoomChannel)
    const presence = new PresenceManager()
    socket.setPresenceManager(presence)
    socket.on('connect', ({ socket: connected }) => {
      connectedIds.push(connected.id)
    })
    await socket.boot({ httpServer, config: {}, channelRouter: router, logger: new RecordingLogger() })
    const port = await listen(httpServer)
    const observer = await connectClient(port)
    await waitFor(() => connectedIds.length === 1)
    let view: string[] = []
    observer.on('message', (raw) => {
      const frame = JSON.parse(raw.toString())

      if (frame.event === 'presence:update') {
        view = frame.data.users.map((user: { id: string }) => user.id)
      }
    })
    await sendAndWaitForAck(observer, { type: 'subscribe', channel: 'presence/a' })
    const second = await connectClient(port)
    await waitFor(() => connectedIds.length === 2)
    let third: WebSocket | undefined

    try {
      second.send(JSON.stringify({ type: 'subscribe', channel: 'presence/a' }))
      await memberJoinStarted.promise
      third = await connectClient(port)
      await sendAndWaitForAck(third, { type: 'subscribe', channel: 'presence/a' })
      await waitFor(() => view.length === 3)

      second.terminate()
      await waitFor(() => view.length === 2, 1000)
      assert.deepEqual(view, ['observer', 'm3'])
      assert.deepEqual(hooks, [])

      releaseMemberJoin.resolve()
      await waitFor(() => hooks.length === 1, 1000)
      assert.deepEqual(hooks, ['left:m2'])
      const count = await presence.count('presence/a')
      assert.equal(count, 2)
    } finally {
      releaseMemberJoin.resolve()
      second.terminate()
      third?.terminate()
      observer.terminate()
      await socket.close()
      await closeHttpServer(httpServer)
    }
  })

  test('skips onMemberLeave when the member rejoined while its onMemberJoin was running', async ({ assert }) => {
    const memberJoinStarted = Promise.withResolvers<void>()
    const releaseMemberJoin = Promise.withResolvers<void>()
    const hooks: string[] = []
    const connectedIds: string[] = []
    const memberIds = ['observer', 'm2', 'm3', 'm2']
    let blockMemberJoin = true

    class RoomChannel extends BaseChannel {
      static pattern = 'presence/:roomId'
      static options = { presence: true }

      getPresenceInfo(socket: { id: string }) {
        return { id: memberIds[connectedIds.indexOf(socket.id)], data: {} }
      }

      async onMemberJoin(_socket: unknown, member: { id: string }) {
        hooks.push(`joined:${member.id}`)

        if (member.id !== 'm2' || !blockMemberJoin) {
          return
        }

        blockMemberJoin = false
        memberJoinStarted.resolve()
        await releaseMemberJoin.promise
      }

      async onMemberLeave(_socket: unknown, member: { id: string }) {
        hooks.push(`left:${member.id}`)
      }
    }

    const httpServer = createServer()
    const socket = new SocketService()
    const router = new ChannelRouter()
    router.register(RoomChannel)
    const presence = new PresenceManager()
    socket.setPresenceManager(presence)
    socket.on('connect', ({ socket: connected }) => {
      connectedIds.push(connected.id)
    })
    await socket.boot({ httpServer, config: {}, channelRouter: router, logger: new RecordingLogger() })
    const port = await listen(httpServer)
    const observer = await connectClient(port)
    await waitFor(() => connectedIds.length === 1)
    let view: string[] = []
    observer.on('message', (raw) => {
      const frame = JSON.parse(raw.toString())

      if (frame.event === 'presence:update') {
        view = frame.data.users.map((user: { id: string }) => user.id)
      }
    })
    await sendAndWaitForAck(observer, { type: 'subscribe', channel: 'presence/a' })
    const second = await connectClient(port)
    await waitFor(() => connectedIds.length === 2)
    let third: WebSocket | undefined

    try {
      second.send(JSON.stringify({ type: 'subscribe', channel: 'presence/a' }))
      await memberJoinStarted.promise
      third = await connectClient(port)
      await sendAndWaitForAck(third, { type: 'subscribe', channel: 'presence/a' })
      await waitFor(() => view.length === 3)

      second.terminate()
      await waitFor(() => view.length === 2, 1000)
      const rejoined = await connectClient(port)
      await sendAndWaitForAck(rejoined, { type: 'subscribe', channel: 'presence/a' })

      releaseMemberJoin.resolve()
      await sleep(50)
      assert.deepEqual(view, ['observer', 'm3', 'm2'])
      assert.deepEqual(hooks, ['joined:observer', 'joined:m2', 'joined:m3', 'joined:m2'])
      rejoined.terminate()
    } finally {
      releaseMemberJoin.resolve()
      second.terminate()
      third?.terminate()
      observer.terminate()
      await socket.close()
      await closeHttpServer(httpServer)
    }
  })

  test('joins a member once when its other socket leaves during the presence fetch', async ({ assert }) => {
    const joins: string[] = []

    class RoomChannel extends BaseChannel {
      static pattern = 'presence/:roomId'
      static options = { presence: true }

      getPresenceInfo() {
        return { id: 'alice', data: {} }
      }

      async onMemberJoin(_socket: unknown, member: { id: string }) {
        joins.push(member.id)
      }
    }

    // Every presence snapshot waits this long for other nodes on the bus.
    const transport = { ...makeTransportConfig(), presenceTimeout: 100 }
    const httpServer = createServer()
    const socket = new SocketService()
    const router = new ChannelRouter()
    router.register(RoomChannel)
    const presence = new PresenceManager()
    socket.setPresenceManager(presence)
    await socket.boot({ httpServer, config: { transport }, channelRouter: router, logger: new RecordingLogger() })
    const port = await listen(httpServer)
    const firstTab = await connectClient(port)
    const secondTab = await connectClient(port)

    try {
      await sendAndWaitForAck(firstTab, { type: 'subscribe', channel: 'presence/a' })
      const secondJoin = sendAndWaitForAck(secondTab, { type: 'subscribe', channel: 'presence/a' })
      // The second tab has joined, so its snapshot is now waiting on the bus.
      await waitFor(() => presence.getLocalSockets('presence/a').length === 2)
      await sendAndWaitForAck(firstTab, { type: 'unsubscribe', channel: 'presence/a' })
      await secondJoin

      assert.deepEqual(joins, ['alice'])
    } finally {
      firstTab.terminate()
      secondTab.terminate()
      await socket.close()
      await closeHttpServer(httpServer)
    }
  })

  test('announces a member that leaves while its onJoin is running', async ({ assert }) => {
    const joinStarted = Promise.withResolvers<void>()
    const releaseJoin = Promise.withResolvers<void>()
    let blockJoin = true

    class RoomChannel extends BaseChannel {
      static pattern = 'presence/:roomId'
      static options = { presence: true }

      getPresenceInfo(socket: { id: string }) {
        return { id: socket.id, data: {} }
      }

      async onJoin() {
        if (!blockJoin) {
          return
        }

        blockJoin = false
        joinStarted.resolve()
        await releaseJoin.promise
      }
    }

    const httpServer = createServer()
    const socket = new SocketService()
    const router = new ChannelRouter()
    const connectedIds: string[] = []
    router.register(RoomChannel)
    socket.setPresenceManager(new PresenceManager())
    socket.on('connect', ({ socket: connected }) => {
      connectedIds.push(connected.id)
    })
    await socket.boot({ httpServer, config: {}, channelRouter: router, logger: new RecordingLogger() })
    const port = await listen(httpServer)
    const joiner = await connectClient(port)
    await waitFor(() => connectedIds.length === 1)
    const observer = await connectClient(port)
    await waitFor(() => connectedIds.length === 2)
    const [joinerId, observerId] = connectedIds
    const updates: string[][] = []
    observer.on('message', (raw) => {
      const frame = JSON.parse(raw.toString())

      if (frame.type === 'event' && frame.event === 'presence:update') {
        updates.push(frame.data.users.map((user: { id: string }) => user.id))
      }
    })

    try {
      joiner.send(JSON.stringify({ type: 'subscribe', channel: 'presence/a' }))
      await joinStarted.promise

      const joinedAck = await sendAndWaitForAck(observer, { type: 'subscribe', channel: 'presence/a' })
      const joined = presenceFromAck(joinedAck, 'presence/a')

      assert.includeMembers(
        joined.users.map((user) => user.id),
        [joinerId],
      )

      // The joiner's onJoin is still running; its leave is announced anyway.
      joiner.terminate()
      await waitFor(() => updates.at(-1)?.join() === observerId, 1000)
    } finally {
      releaseJoin.resolve()
      joiner.terminate()
      observer.terminate()
      await socket.close()
      await closeHttpServer(httpServer)
    }
  })

  test('waits for hung hooks once across closeWebSockets and close', async ({ assert }) => {
    const leaveStarted = Promise.withResolvers<void>()

    class ChatChannel extends BaseChannel {
      static pattern = 'chat/:roomId'

      async onLeave() {
        leaveStarted.resolve()
        await new Promise(() => {})
      }
    }

    const httpServer = createServer()
    const socket = new SocketService()
    const router = new ChannelRouter()
    router.register(ChatChannel)
    await socket.boot({
      httpServer,
      config: { websocket: { shutdownTimeout: 300 } },
      channelRouter: router,
      logger: new RecordingLogger(),
    })
    const clientPort = await listen(httpServer)
    const client = await connectClient(clientPort)

    try {
      await sendAndWaitForAck(client, { type: 'subscribe', channel: 'chat/a' })

      // The provider's shutdown sequence: close clients before the HTTP drain, then close().
      const started = Date.now()
      await socket.closeWebSockets()
      await leaveStarted.promise
      await socket.close()
      const elapsed = Date.now() - started

      assert.isAtLeast(elapsed, 290)
      assert.isBelow(elapsed, 500)
    } finally {
      client.terminate()
      await socket.close().catch(() => {})
      await closeHttpServer(httpServer)
    }
  })

  test('drops broadcasts sent while the transport is closing', async ({ assert }) => {
    const { state, driver } = makeQuittingTransport()
    const httpServer = createServer()
    const socket = new SocketService()
    await socket.boot({
      httpServer,
      config: { transport: { driver } },
      channelRouter: new ChannelRouter(),
      logger: new RecordingLogger(),
    })

    try {
      // Application code, such as a queue job, keeps broadcasting during shutdown.
      const closing = socket.close()
      await state.disconnectStarted.promise
      socket.broadcast('maintenance', { active: true })
      socket.to('chat/general').emit('chat:message', { body: 'late' })

      await closing
      assert.equal(socket.status, 'stopped')
      assert.equal(state.publishesDuringDisconnect, 0)
    } finally {
      await socket.close().catch(() => {})
      await closeHttpServer(httpServer)
    }
  })
  test('resolves close when the transport does not disconnect before the shutdown deadline', async ({ assert }) => {
    const disconnectStarted = Promise.withResolvers<void>()

    const driver = () => {
      const transport: Transport = {
        setId() {
          return transport
        },
        onReconnect() {},
        async publish() {},
        async subscribe() {},
        async unsubscribe() {},
        async disconnect() {
          disconnectStarted.resolve()
          await new Promise(() => {})
        },
      }

      return transport
    }

    const httpServer = createServer()
    const socket = new SocketService()
    await socket.boot({
      httpServer,
      config: {
        websocket: { shutdownTimeout: 20 },
        transport: { driver },
      },
      channelRouter: new ChannelRouter(),
      logger: new RecordingLogger(),
    })

    const closing = socket.close()
    await disconnectStarted.promise
    await mustResolve(closing)

    assert.equal(socket.status, 'stopped')
    assert.equal(httpServer.listenerCount('upgrade'), 0)
    await closeHttpServer(httpServer)
  })

  test('boots without requiring distributed presence fetches', async ({ assert }) => {
    const httpServer = createServer()
    const socket = new SocketService()
    const presence = new PresenceManager()

    socket.setPresenceManager(presence)

    await socket.boot({ httpServer, config: {}, channelRouter: new ChannelRouter(), logger: new RecordingLogger() })

    try {
      const snapshot = await presence.snapshot('presence/general')
      assert.deepEqual(snapshot, {
        channel: 'presence/general',
        users: [],
        count: 0,
      })
    } finally {
      await socket.close()
      httpServer.close()
    }
  })

  test('uses local presence snapshots after the distributed bus closes', async ({ assert }) => {
    const httpServer = createServer()
    const socket = new SocketService()
    const presence = new PresenceManager()
    socket.setPresenceManager(presence)

    await socket.boot({
      httpServer,
      config: { transport: makeTransportConfig() },
      channelRouter: new ChannelRouter(),
      logger: new RecordingLogger(),
    })
    await socket.close()

    const snapshot = await presence.snapshot('presence/general')
    assert.deepEqual(snapshot, {
      channel: 'presence/general',
      users: [],
      count: 0,
    })
    await closeHttpServer(httpServer)
  })

  test('boots using only websocket configuration', async ({ assert }) => {
    const httpServer = createServer()
    const socket = new SocketService()
    const logger = new RecordingLogger()

    await socket.boot({
      httpServer,
      config: {
        websocket: {
          path: '/socket',
        },
      },
      channelRouter: new ChannelRouter(),
      logger,
    })

    await socket.close()
    httpServer.close()

    assert.lengthOf(logger.warnings, 0)
  })

  test('leaves unmatched upgrade paths for other upgrade listeners', async ({ assert }) => {
    const httpServer = createServer()
    const socket = new SocketService()

    await socket.boot({
      httpServer,
      config: {
        websocket: {
          path: '/socket',
        },
      },
      channelRouter: new ChannelRouter(),
      logger: new RecordingLogger(),
    })
    httpServer.on('upgrade', (request, rawSocket) => {
      const url = new URL(request.url ?? '/', 'ws://localhost')

      if (url.pathname !== '/other') {
        return
      }

      rawSocket.write('HTTP/1.1 418 Other Upgrade\r\n\r\n')
      rawSocket.destroy()
    })
    const port = await listen(httpServer)
    const { client, response } = await upgradeRawWebSocket(port, '/other')

    try {
      assert.isTrue(response.startsWith('HTTP/1.1 418 Other Upgrade'))
      assert.equal(socket.connectionsCount, 0)
    } finally {
      client.destroy()
      await socket.close()
      await closeHttpServer(httpServer)
    }
  }).timeout(10_000)

  test('authenticates a socket during the HTTP upgrade', async ({ assert }) => {
    const httpServer = createServer()
    const socket = new SocketService<{ id: string }>()
    let connectedSocketId: string | undefined

    socket.on('connect', ({ socket: connectedSocket }) => {
      connectedSocketId = connectedSocket.id
    })

    await socket.boot({
      httpServer,
      config: {
        websocket: {
          authenticate() {
            return { id: 'user-1' }
          },
        },
      },
      channelRouter: new ChannelRouter(),
      logger: new RecordingLogger(),
    })
    const port = await listen(httpServer)

    const client = new WebSocket(`ws://127.0.0.1:${port}/socket`, {
      headers: { 'x-request-id': 'req-1' },
    })

    try {
      await new Promise<void>((resolve, reject) => {
        client.once('open', resolve)
        client.once('error', reject)
      })

      const connectedSocket = present(socket.getSocket(present(connectedSocketId)))

      assert.deepEqual(connectedSocket.user, { id: 'user-1' })
      assert.deepEqual(connectedSocket.getUserOrFail(), { id: 'user-1' })
      assert.deepEqual(connectedSocket.raw.data, {})
      assert.notProperty(connectedSocket.raw, 'request')
      assert.notProperty(connectedSocket.raw, 'httpContext')

      connectedSocket.user = undefined

      assert.throws(() => connectedSocket.getUserOrFail(), SocketResponseError, 'Unauthorized')
    } finally {
      client.close()
      await socket.close()
      await closeHttpServer(httpServer)
    }
  }).timeout(10_000)

  test('rejects cross-origin browser upgrades before authentication', async ({ assert }) => {
    const httpServer = createServer()
    const socket = new SocketService()
    let authenticationCalls = 0

    await socket.boot({
      httpServer,
      config: {
        websocket: {
          authenticate() {
            authenticationCalls += 1

            return { id: 'user-1' }
          },
        },
      },
      channelRouter: new ChannelRouter(),
      logger: new RecordingLogger(),
    })
    const port = await listen(httpServer)
    const { client, response } = await upgradeRawWebSocket(port, '/socket', ['Origin: https://attacker.example'])

    try {
      assert.isTrue(response.startsWith('HTTP/1.1 403 Forbidden'))
      assert.equal(authenticationCalls, 0)
      assert.equal(socket.connectionsCount, 0)
    } finally {
      client.destroy()
      await socket.close()
      await closeHttpServer(httpServer)
    }
  }).timeout(10_000)

  test('trusts X-Forwarded-Proto for the same-origin default behind a TLS proxy', async ({ assert }) => {
    const httpServer = createServer()
    const socket = new SocketService()
    await socket.boot({ httpServer, config: {}, channelRouter: new ChannelRouter(), logger: new RecordingLogger() })
    const port = await listen(httpServer)

    const { client, response } = await upgradeRawWebSocket(port, '/socket', [
      `Origin: https://127.0.0.1:${port}`,
      'X-Forwarded-Proto: https',
    ])

    try {
      assert.isTrue(response.startsWith('HTTP/1.1 101 Switching Protocols'))
    } finally {
      client.destroy()
      await socket.close()
      await closeHttpServer(httpServer)
    }
  }).timeout(10_000)

  test('uses a configured origin policy instead of the same-origin default', async ({ assert }) => {
    const httpServer = createServer()
    const socket = new SocketService()

    await socket.boot({
      httpServer,
      config: { websocket: { origin: ['https://app.example'] } },
      channelRouter: new ChannelRouter(),
      logger: new RecordingLogger(),
    })
    const port = await listen(httpServer)
    const sameOrigin = await upgradeRawWebSocket(port, '/socket', [`Origin: http://127.0.0.1:${port}`])
    const configuredOrigin = await upgradeRawWebSocket(port, '/socket', ['Origin: https://app.example'])
    const withoutOrigin = await upgradeRawWebSocket(port)

    try {
      assert.isTrue(sameOrigin.response.startsWith('HTTP/1.1 403 Forbidden'))
      assert.isTrue(configuredOrigin.response.startsWith('HTTP/1.1 101 Switching Protocols'))
      assert.isTrue(withoutOrigin.response.startsWith('HTTP/1.1 101 Switching Protocols'))
    } finally {
      for (const { client } of [sameOrigin, configuredOrigin, withoutOrigin]) {
        client.destroy()
      }

      await socket.close()
      await closeHttpServer(httpServer)
    }
  }).timeout(10_000)

  test('supports the AdonisJS CORS origin value shapes', async ({ assert }) => {
    const cases: Array<{
      policy: NonNullable<NonNullable<SocketConfig['websocket']>['origin']>
      requestOrigin: string
      status: string
    }> = [
      { policy: true, requestOrigin: 'https://any.example', status: '101 Switching Protocols' },
      { policy: false, requestOrigin: 'https://any.example', status: '403 Forbidden' },
      { policy: '*', requestOrigin: 'https://any.example', status: '101 Switching Protocols' },
      {
        policy: 'https://one.example,https://two.example',
        requestOrigin: 'https://two.example',
        status: '101 Switching Protocols',
      },
      {
        policy: ['https://app.example'],
        requestOrigin: 'https://app.example',
        status: '101 Switching Protocols',
      },
      // Origins match exactly: a prefix of an allowed origin is another site.
      {
        policy: 'https://app.example.com',
        requestOrigin: 'https://app.example.co',
        status: '403 Forbidden',
      },
    ]

    for (const testCase of cases) {
      const httpServer = createServer()
      const socket = new SocketService()

      await socket.boot({
        httpServer,
        config: { websocket: { origin: testCase.policy } },
        channelRouter: new ChannelRouter(),
        logger: new RecordingLogger(),
      })
      const port = await listen(httpServer)
      const { client, response } = await upgradeRawWebSocket(port, '/socket', [`Origin: ${testCase.requestOrigin}`])

      try {
        assert.isTrue(response.startsWith(`HTTP/1.1 ${testCase.status}`))
      } finally {
        client.destroy()
        await socket.close()
        await closeHttpServer(httpServer)
      }
    }
  }).timeout(10_000)

  test('resolves allowed origins from the request origin and HTTP context', async ({ assert }) => {
    const httpServer = createServer()
    const socket = new SocketService()
    let receivedOrigin: string | undefined
    let receivedContext: unknown
    let authenticationCalls = 0

    await socket.boot({
      httpServer,
      config: {
        websocket: {
          origin(origin, httpContext) {
            receivedOrigin = origin
            receivedContext = httpContext

            return origin === 'https://app.example'
          },
          authenticate() {
            authenticationCalls += 1

            return { id: 'user-1' }
          },
        },
      },
      channelRouter: new ChannelRouter(),
      logger: new RecordingLogger(),
    })
    const port = await listen(httpServer)
    const accepted = await upgradeRawWebSocket(port, '/socket', ['Origin: https://app.example'])
    const rejected = await upgradeRawWebSocket(port, '/socket', ['Origin: https://attacker.example'])

    try {
      assert.isTrue(accepted.response.startsWith('HTTP/1.1 101 Switching Protocols'))
      assert.isTrue(rejected.response.startsWith('HTTP/1.1 403 Forbidden'))
      assert.equal(receivedOrigin, 'https://attacker.example')
      assert.isDefined(receivedContext)
      assert.equal(authenticationCalls, 1)
    } finally {
      accepted.client.destroy()
      rejected.client.destroy()
      await socket.close()
      await closeHttpServer(httpServer)
    }
  }).timeout(10_000)

  test('reports rejected lifecycle listeners without failing the socket service', async ({ assert }) => {
    const httpServer = createServer()
    const socket = new SocketService()
    const logger = new RecordingLogger()

    const listenerError = new Error('connect listener failed')

    socket.on('connect', async () => {
      throw listenerError
    })

    await socket.boot({ httpServer, config: {}, channelRouter: new ChannelRouter(), logger })
    const port = await listen(httpServer)
    const client = await connectClient(port)

    try {
      await waitFor(() => logger.warnings.length === 1)
      assert.equal(socket.status, 'ready')
      assert.match(String(logger.warnings[0][0]), /listener failed/)
      assert.strictEqual(logger.warnings[0][2], listenerError)
    } finally {
      client.close()
      await socket.close()
      await closeHttpServer(httpServer)
    }
  }).timeout(10_000)

  test('rejects the HTTP upgrade when authentication fails', async ({ assert }) => {
    await assertUpgradeRejectedByAuthentication(assert, () => false)
  }).timeout(10_000)

  test('rejects the HTTP upgrade when authentication returns undefined', async ({ assert }) => {
    await assertUpgradeRejectedByAuthentication(assert, () => undefined)
  }).timeout(10_000)

  test('rejects the HTTP upgrade when authentication throws', async ({ assert }) => {
    await assertUpgradeRejectedByAuthentication(assert, () => {
      throw new Error('Unauthorized')
    })
  }).timeout(10_000)

  test('logs authentication exceptions without exposing them to the client', async ({ assert }) => {
    const httpServer = createServer()
    const socket = new SocketService()
    const logger = new RecordingLogger()
    const authenticationError = new Error('authentication backend secret')

    await socket.boot({
      httpServer,
      config: {
        websocket: {
          authenticate() {
            throw authenticationError
          },
        },
      },
      channelRouter: new ChannelRouter(),
      logger,
    })
    const port = await listen(httpServer)
    const { client, response } = await upgradeRawWebSocket(port)

    try {
      const warnings = logger.warnings
      assert.isTrue(response.startsWith('HTTP/1.1 401 Unauthorized'))
      assert.isTrue(warnings.some((warning) => warning.includes(authenticationError)))
      assert.notInclude(response, authenticationError.message)
    } finally {
      client.destroy()
      await socket.close()
      await closeHttpServer(httpServer)
    }
  }).timeout(10_000)

  test('terminates sockets that miss the configured heartbeat pong', async ({ assert }) => {
    const httpServer = createServer()
    const socket = new SocketService()
    let disconnected = false

    socket.on('disconnect', () => {
      disconnected = true
    })

    await socket.boot({
      httpServer,
      config: {
        websocket: {
          pingInterval: '10ms',
          pingTimeout: '20ms',
        },
      },
      channelRouter: new ChannelRouter(),
      logger: new RecordingLogger(),
    })
    const port = await listen(httpServer)
    const client = await connectRawWebSocket(port)

    try {
      await waitFor(() => disconnected && socket.connectionsCount === 0, 1000)

      assert.isTrue(client.destroyed)
    } finally {
      client.destroy()
      await socket.close()
      await closeHttpServer(httpServer)
    }
  }).timeout(10_000)

  test('keeps sockets that answer the heartbeat ping', async ({ assert }) => {
    const httpServer = createServer()
    const socket = new SocketService()
    let disconnected = false
    socket.on('disconnect', () => {
      disconnected = true
    })

    await socket.boot({
      httpServer,
      config: { websocket: { pingInterval: '10ms', pingTimeout: '20ms' } },
      channelRouter: new ChannelRouter(),
      logger: new RecordingLogger(),
    })
    // The ws client answers pings with pongs on its own.
    const clientPort = await listen(httpServer)
    const client = await connectClient(clientPort)

    try {
      await sleep(150)

      assert.isFalse(disconnected)
      assert.equal(socket.connectionsCount, 1)
    } finally {
      client.terminate()
      await socket.close()
      await closeHttpServer(httpServer)
    }
  }).timeout(10_000)

  test('validates heartbeat durations when booting the service', async ({ assert }) => {
    const httpServer = createServer()
    const socket = new SocketService()

    await assert.rejects(
      () =>
        socket.boot({
          httpServer,
          config: {
            websocket: {
              pingTimeout: 'nope',
            },
          },
          channelRouter: new ChannelRouter(),
          logger: new RecordingLogger(),
        }),
      'websocket.pingTimeout must be a positive duration',
    )

    assert.equal(socket.status, 'failed')
    assert.equal(socket.health().lastError, 'websocket.pingTimeout must be a positive duration')

    await socket.close()
    await closeHttpServer(httpServer)
  })

  test('validates websocket message limits when booting the service', async ({ assert }) => {
    const cases: Array<[SocketConfig['websocket'], string]> = [
      [{ maxPayload: 0 }, 'websocket.maxPayload must be a positive integer'],
      [{ maxQueuedMessages: 0 }, 'websocket.maxQueuedMessages must be a positive integer'],
      [{ maxMessagesPerInterval: 0 }, 'websocket.maxMessagesPerInterval must be a positive integer'],
      [{ messageRateInterval: 'nope' }, 'websocket.messageRateInterval must be a positive duration'],
      [{ maxBufferedAmount: 0 }, 'websocket.maxBufferedAmount must be a positive integer'],
      [{ maxOutboundPayload: 0 }, 'websocket.maxOutboundPayload must be a positive integer'],
      [{ maxSubscriptionsPerSocket: 0 }, 'websocket.maxSubscriptionsPerSocket must be a positive integer'],
      [{ maxChannelNameLength: 0 }, 'websocket.maxChannelNameLength must be a positive integer'],
    ]

    for (const [websocket, message] of cases) {
      const httpServer = createServer()
      const socket = new SocketService()

      await assert.rejects(
        () =>
          socket.boot({
            httpServer,
            config: { websocket },
            channelRouter: new ChannelRouter(),
            logger: new RecordingLogger(),
          }),
        message,
      )

      await socket.close()
      await closeHttpServer(httpServer)
    }
  })

  test('cleans heartbeat timers atomically when the service closes', async ({ assert }) => {
    const httpServer = createServer()
    const socket = new SocketService()
    let missedPings = 0

    socket.on('connect', ({ socket: connectedSocket }) => {
      connectedSocket.raw.connection.ping = () => {
        missedPings += 1
      }
    })

    await socket.boot({
      httpServer,
      config: {
        websocket: {
          pingInterval: 10,
          pingTimeout: 1000,
        },
      },
      channelRouter: new ChannelRouter(),
      logger: new RecordingLogger(),
    })
    const port = await listen(httpServer)
    const client = await connectClient(port)

    try {
      await waitFor(() => missedPings > 0, 1000)

      await mustResolve(socket.close())

      assert.equal(socket.connectionsCount, 0)
    } finally {
      client.close()
      await socket.close()
      await closeHttpServer(httpServer)
    }
  }).timeout(10_000)

  test('rejects malformed subscribe payloads without creating a subscription', async ({ assert }) => {
    class ChatChannel extends BaseChannel {
      static pattern = 'chat/:roomId'
    }

    const httpServer = createServer()
    const socket = new SocketService()
    const router = new ChannelRouter()
    router.register(ChatChannel)

    await socket.boot({ httpServer, config: {}, channelRouter: router, logger: new RecordingLogger() })
    const port = await listen(httpServer)
    const client = await connectClient(port)
    const received: unknown[] = []

    listenForEvents(client, 'notice', received)

    try {
      const ack = await sendAndWaitForAck(client, {
        type: 'subscribe',
        channel: 42,
      })

      assert.equal(ack.type, 'ack')
      assert.equal(ack.ok, false)
      assert.equal(ack.error, 'Invalid socket message')

      socket.to('chat/general').emit('notice', { text: 'should not arrive' })
      await sleep(75)

      assert.lengthOf(received, 0)
    } finally {
      client.close()
      await socket.close()
      await closeHttpServer(httpServer)
    }
  }).timeout(10_000)

  test('rejects subscriptions beyond configured count and channel name limits', async ({ assert }) => {
    class ChatChannel extends BaseChannel {
      static pattern = 'chat/:roomId'
    }

    const httpServer = createServer()
    const socket = new SocketService()
    const router = new ChannelRouter()
    router.register(ChatChannel)

    await socket.boot({
      httpServer,
      config: { websocket: { maxSubscriptionsPerSocket: 1, maxChannelNameLength: 12 } },
      channelRouter: router,
      logger: new RecordingLogger(),
    })
    const port = await listen(httpServer)
    const client = await connectClient(port)

    try {
      const ack = await sendAndWaitForAck(client, { type: 'subscribe', channel: 'chat/first' })
      assert.equal(ack.ok, true)
      const secondAck = await sendAndWaitForAck(client, { type: 'subscribe', channel: 'chat/second' })
      assert.deepInclude(secondAck, {
        ok: false,
        error: 'Socket subscription limit exceeded',
      })
      const thirdAck = await sendAndWaitForAck(client, { type: 'subscribe', channel: 'chat/name-too-long' })
      assert.deepInclude(thirdAck, {
        ok: false,
        error: 'Channel name is too long',
      })
    } finally {
      client.close()
      await socket.close()
      await closeHttpServer(httpServer)
    }
  }).timeout(10_000)

  test('rolls back subscriptions whose presence ack cannot be serialized', async ({ assert }) => {
    let joinHooks = 0

    class PresenceChannel extends BaseChannel {
      static pattern = 'presence/:roomId'
      static options = { presence: true }

      getPresenceInfo() {
        return { id: 'user-1', data: { name: 'Ada', secretCounter: 1n } }
      }

      async onMemberJoin() {
        joinHooks += 1
      }

      async onJoin() {
        joinHooks += 1
      }
    }

    const httpServer = createServer()
    const socket = new SocketService()
    const router = new ChannelRouter()
    const presence = new PresenceManager()
    let subscribed = false
    router.register(PresenceChannel)
    socket.setPresenceManager(presence)
    socket.on('subscribe', () => {
      subscribed = true
    })

    await socket.boot({ httpServer, config: {}, channelRouter: router, logger: new RecordingLogger() })
    const port = await listen(httpServer)
    const client = await connectClient(port)

    try {
      const ack = await sendAndWaitForAck(client, {
        type: 'subscribe',
        channel: 'presence/general',
      })

      assert.deepInclude(ack, {
        type: 'ack',
        ok: false,
        error: 'Subscription response is not serializable',
      })
      assert.isFalse(subscribed)
      assert.equal(joinHooks, 0)
      const count = await presence.count('presence/general')
      assert.equal(count, 0)
    } finally {
      client.close()
      await socket.close()
      await closeHttpServer(httpServer)
    }
  }).timeout(10_000)

  test('returns a correlated failure when a channel handler response cannot be serialized', async ({ assert }) => {
    class ChatChannel extends BaseChannel {
      static pattern = 'chat/:roomId'

      @onMessage('counter')
      counter() {
        return { counter: 1n }
      }
    }

    const httpServer = createServer()
    const socket = new SocketService()
    const router = new ChannelRouter()
    router.register(ChatChannel)

    await socket.boot({ httpServer, config: {}, channelRouter: router, logger: new RecordingLogger() })
    const port = await listen(httpServer)
    const client = await connectClient(port)

    try {
      const subscribed = await sendAndWaitForAck(client, { type: 'subscribe', channel: 'chat/general' })
      assert.equal(subscribed.ok, true)

      const ack = await sendAndWaitForAck(client, {
        type: 'message',
        channel: 'chat/general',
        event: 'counter',
      })

      assert.deepInclude(ack, {
        type: 'ack',
        ok: false,
        error: 'Handler response is not serializable',
      })
    } finally {
      client.close()
      await socket.close()
      await closeHttpServer(httpServer)
    }
  }).timeout(10_000)

  test('only exposes intentional authorization and handler errors', async ({ assert }) => {
    let denyPublic = true

    class PublicChannel extends BaseChannel {
      static pattern = 'public/:roomId'
      static middlewares = [
        async (_ctx: unknown, next: () => Promise<void>) => {
          if (denyPublic) {
            throw new SocketResponseError('Visible denial')
          }

          await next()
        },
      ]
      @onMessage('fail')
      fail() {
        return Promise.reject(new SocketResponseError('Visible handler failure'))
      }
    }

    class PrivateAuthorizationChannel extends BaseChannel {
      static pattern = 'private-auth/:roomId'
      static middlewares = [() => Promise.reject(new Error('database password leaked'))]
    }

    class PrivateHandlerChannel extends BaseChannel {
      static pattern = 'private-handler/:roomId'
      @onMessage('fail')
      fail() {
        return Promise.reject(new Error('internal token leaked'))
      }
    }

    class BrokenChannel extends BaseChannel {
      static pattern = 'broken/:roomId'

      constructor() {
        super()
        throw new Error('constructor secret leaked')
      }
    }

    const httpServer = createServer()
    const socket = new SocketService()
    const router = new ChannelRouter()
    const logger = new RecordingLogger()
    router.register(PublicChannel)
    router.register(PrivateAuthorizationChannel)
    router.register(PrivateHandlerChannel)
    router.register(BrokenChannel)

    await socket.boot({ httpServer, config: {}, channelRouter: router, logger })
    const port = await listen(httpServer)
    const client = await connectClient(port)

    try {
      const publicDenied = await sendAndWaitForAck(client, { type: 'subscribe', channel: 'public/general' })

      assert.deepInclude(publicDenied, { ok: false, error: 'Visible denial' })

      const authorizationDenied = await sendAndWaitForAck(client, {
        type: 'subscribe',
        channel: 'private-auth/general',
      })

      assert.deepInclude(authorizationDenied, { ok: false, error: 'Authorization failed' })

      denyPublic = false
      const publicAccepted = await sendAndWaitForAck(client, { type: 'subscribe', channel: 'public/general' })

      assert.equal(publicAccepted.ok, true)

      const visibleFailure = await sendAndWaitForAck(client, {
        type: 'message',
        channel: 'public/general',
        event: 'fail',
      })

      assert.deepInclude(visibleFailure, { ok: false, error: 'Visible handler failure' })

      const privateAccepted = await sendAndWaitForAck(client, {
        type: 'subscribe',
        channel: 'private-handler/general',
      })

      assert.equal(privateAccepted.ok, true)

      const hiddenFailure = await sendAndWaitForAck(client, {
        type: 'message',
        channel: 'private-handler/general',
        event: 'fail',
      })

      assert.deepInclude(hiddenFailure, { ok: false, error: 'Handler error' })

      const brokenSubscribe = await sendAndWaitForAck(client, { type: 'subscribe', channel: 'broken/general' })

      assert.deepInclude(brokenSubscribe, {
        ok: false,
        error: 'Unexpected socket error',
      })

      const warnings = logger.warnings
      assert.isTrue(
        warnings.some((warning) =>
          warning.some((value) => value instanceof Error && value.message === 'database password leaked'),
        ),
      )
      assert.isTrue(
        warnings.some((warning) =>
          warning.some((value) => value instanceof Error && value.message === 'internal token leaked'),
        ),
      )
      assert.isTrue(
        warnings.some((warning) =>
          warning.some((value) => value instanceof Error && value.message === 'constructor secret leaked'),
        ),
      )
    } finally {
      client.close()
      await socket.close()
      await closeHttpServer(httpServer)
    }
  }).timeout(10_000)

  test('rejects malformed unsubscribe payloads without leaving the subscription', async ({ assert }) => {
    class ChatChannel extends BaseChannel {
      static pattern = 'chat/:roomId'
    }

    const httpServer = createServer()
    const socket = new SocketService()
    const router = new ChannelRouter()
    router.register(ChatChannel)

    await socket.boot({ httpServer, config: {}, channelRouter: router, logger: new RecordingLogger() })
    const port = await listen(httpServer)
    const client = await connectClient(port)
    const received: unknown[] = []

    listenForEvents(client, 'notice', received)

    try {
      const subscribeAck = await sendAndWaitForAck(client, {
        type: 'subscribe',
        channel: 'chat/general',
      })

      assert.equal(subscribeAck.ok, true)

      const unsubscribeAck = await sendAndWaitForAck(client, {
        type: 'unsubscribe',
        channel: null,
      })

      assert.equal(unsubscribeAck.type, 'ack')
      assert.equal(unsubscribeAck.ok, false)
      assert.equal(unsubscribeAck.error, 'Invalid socket message')

      socket.to('chat/general').emit('notice', { text: 'still subscribed' })
      await waitFor(() => received.length === 1)

      assert.deepEqual(received, [{ text: 'still subscribed' }])
    } finally {
      client.close()
      await socket.close()
      await closeHttpServer(httpServer)
    }
  }).timeout(10_000)

  test('emits unsubscribe only when a subscription is removed', async ({ assert }) => {
    class ChatChannel extends BaseChannel {
      static pattern = 'chat/:roomId'
    }

    const httpServer = createServer()
    const socket = new SocketService()
    const router = new ChannelRouter()
    const unsubscribedChannels: string[] = []
    router.register(ChatChannel)
    socket.on('unsubscribe', ({ channel }) => {
      unsubscribedChannels.push(channel)
    })

    await socket.boot({ httpServer, config: {}, channelRouter: router, logger: new RecordingLogger() })
    const port = await listen(httpServer)
    const client = await connectClient(port)

    try {
      const subscribeAck = await sendAndWaitForAck(client, {
        type: 'subscribe',
        channel: 'chat/general',
      })

      const firstAck = await sendAndWaitForAck(client, {
        type: 'unsubscribe',
        channel: 'chat/general',
      })

      const duplicateAck = await sendAndWaitForAck(client, {
        type: 'unsubscribe',
        channel: 'chat/general',
      })

      assert.equal(subscribeAck.ok, true)
      assert.deepInclude(firstAck, { type: 'ack', ok: true })
      assert.deepInclude(duplicateAck, { type: 'ack', ok: true })
      await waitFor(() => unsubscribedChannels.length === 1)
      assert.deepEqual(unsubscribedChannels, ['chat/general'])
    } finally {
      client.close()
      await socket.close()
      await closeHttpServer(httpServer)
    }
  }).timeout(10_000)

  test('rejects malformed channel message payloads without calling channel handlers', async ({ assert }) => {
    let handledMessages = 0

    class ChatChannel extends BaseChannel {
      static pattern = 'chat/:roomId'
      @onMessage('chat:message')
      async handleMessage() {
        handledMessages += 1
      }
    }

    const httpServer = createServer()
    const socket = new SocketService()
    const router = new ChannelRouter()
    router.register(ChatChannel)

    await socket.boot({ httpServer, config: {}, channelRouter: router, logger: new RecordingLogger() })
    const port = await listen(httpServer)
    const client = await connectClient(port)

    try {
      const subscribeAck = await sendAndWaitForAck(client, {
        type: 'subscribe',
        channel: 'chat/general',
      })

      assert.equal(subscribeAck.ok, true)

      const messageAck = await sendAndWaitForAck(client, {
        type: 'message',
        channel: 'chat/general',
        event: 42,
      })

      assert.equal(messageAck.type, 'ack')
      assert.equal(messageAck.ok, false)
      assert.equal(messageAck.error, 'Invalid socket message')

      await sleep(75)

      assert.equal(handledMessages, 0)
    } finally {
      client.close()
      await socket.close()
      await closeHttpServer(httpServer)
    }
  }).timeout(10_000)

  test('closes sockets that send payloads above the configured limit', async ({ assert }) => {
    let handledMessages = 0

    class ChatChannel extends BaseChannel {
      static pattern = 'chat/:roomId'
      @onMessage('chat:message')
      async handleMessage() {
        handledMessages += 1
      }
    }

    const httpServer = createServer()
    const socket = new SocketService()
    const router = new ChannelRouter()
    router.register(ChatChannel)

    await socket.boot({
      httpServer,
      config: {
        websocket: {
          maxPayload: 256,
        },
      },
      channelRouter: router,
      logger: new RecordingLogger(),
    })
    const port = await listen(httpServer)
    const client = await connectClient(port)

    try {
      const subscribeAck = await sendAndWaitForAck(client, {
        type: 'subscribe',
        channel: 'chat/general',
      })

      assert.equal(subscribeAck.ok, true)

      const closed = waitForClose(client)
      client.send(
        JSON.stringify({
          id: 'too-large',
          type: 'message',
          channel: 'chat/general',
          event: 'chat:message',
          data: 'x'.repeat(512),
        }),
      )

      const close = await closed
      assert.equal(close.code, 1009)
      await sleep(75)
      assert.equal(handledMessages, 0)
    } finally {
      client.close()
      await socket.close()
      await closeHttpServer(httpServer)
    }
  }).timeout(10_000)

  test('closes sockets that exceed the configured queued message limit', async ({ assert }) => {
    let handledMessages = 0
    let handlerStarted = false
    let releaseHandler: (() => void) | undefined

    class SlowChannel extends BaseChannel {
      static pattern = 'chat/:roomId'
      @onMessage('chat:slow')
      async handleSlow() {
        handledMessages += 1
        handlerStarted = true
        await new Promise<void>((resolve) => {
          releaseHandler = resolve
        })
      }
    }

    const httpServer = createServer()
    const socket = new SocketService()
    const router = new ChannelRouter()
    router.register(SlowChannel)

    await socket.boot({
      httpServer,
      config: {
        websocket: {
          maxQueuedMessages: 1,
        },
      },
      channelRouter: router,
      logger: new RecordingLogger(),
    })
    const port = await listen(httpServer)
    const client = await connectClient(port)

    try {
      const subscribeAck = await sendAndWaitForAck(client, {
        type: 'subscribe',
        channel: 'chat/general',
      })

      assert.equal(subscribeAck.ok, true)

      client.send(
        JSON.stringify({
          id: 'slow-message',
          type: 'message',
          channel: 'chat/general',
          event: 'chat:slow',
        }),
      )
      await waitFor(() => handlerStarted)

      const closed = waitForClose(client)
      client.send(
        JSON.stringify({
          id: 'overflow-message',
          type: 'message',
          channel: 'chat/general',
          event: 'chat:overflow',
        }),
      )

      const close = await closed
      assert.equal(close.code, 1008)
      releaseHandler?.()
      await sleep(75)
      assert.equal(handledMessages, 1)
    } finally {
      releaseHandler?.()
      client.close()
      await socket.close()
      await closeHttpServer(httpServer)
    }
  }).timeout(10_000)

  test('closes sockets that exceed the configured inbound message rate', async ({ assert }) => {
    const httpServer = createServer()
    const socket = new SocketService()

    await socket.boot({
      httpServer,
      config: {
        websocket: {
          maxMessagesPerInterval: 2,
          messageRateInterval: '1s',
        },
      },
      channelRouter: new ChannelRouter(),
      logger: new RecordingLogger(),
    })
    const port = await listen(httpServer)
    const client = await connectClient(port)

    try {
      const firstPong = waitForFrame(client, (frame) => frame.id === 'rate-1')
      client.send(JSON.stringify({ id: 'rate-1', type: 'ping' }))
      const firstPongFrame = await firstPong
      assert.deepEqual(firstPongFrame, { id: 'rate-1', type: 'pong' })

      const secondPong = waitForFrame(client, (frame) => frame.id === 'rate-2')
      client.send(JSON.stringify({ id: 'rate-2', type: 'ping' }))
      const secondPongFrame = await secondPong
      assert.deepEqual(secondPongFrame, { id: 'rate-2', type: 'pong' })

      const closed = waitForClose(client)
      client.send(JSON.stringify({ id: 'rate-3', type: 'ping' }))

      const close = await closed
      assert.equal(close.code, 1008)
    } finally {
      client.close()
      await socket.close()
      await closeHttpServer(httpServer)
    }
  }).timeout(10_000)

  test('responds to protocol pings while channel messages are queued', async ({ assert }) => {
    let handlerStarted = false
    let releaseHandler: (() => void) | undefined

    class SlowChannel extends BaseChannel {
      static pattern = 'chat/:roomId'
      @onMessage('chat:slow')
      async handleSlow() {
        handlerStarted = true
        await new Promise<void>((resolve) => {
          releaseHandler = resolve
        })
      }
    }

    const httpServer = createServer()
    const socket = new SocketService()
    const router = new ChannelRouter()
    router.register(SlowChannel)

    await socket.boot({
      httpServer,
      config: {
        websocket: {
          maxQueuedMessages: 1,
        },
      },
      channelRouter: router,
      logger: new RecordingLogger(),
    })
    const port = await listen(httpServer)
    const client = await connectClient(port)

    try {
      const subscribeAck = await sendAndWaitForAck(client, {
        type: 'subscribe',
        channel: 'chat/general',
      })

      assert.equal(subscribeAck.ok, true)

      const slowAck = waitForFrame(client, (frame) => frame.id === 'slow-message')
      client.send(
        JSON.stringify({
          id: 'slow-message',
          type: 'message',
          channel: 'chat/general',
          event: 'chat:slow',
        }),
      )

      await waitFor(() => handlerStarted)

      const pong = waitForFrame(client, (frame) => frame.id === 'ping-while-queued')
      client.send(JSON.stringify({ id: 'ping-while-queued', type: 'ping' }))

      const pongFrame = await pong
      assert.deepEqual(pongFrame, {
        id: 'ping-while-queued',
        type: 'pong',
      })

      releaseHandler?.()
      const slowAckFrame = await slowAck
      assert.equal(slowAckFrame.ok, true)
    } finally {
      releaseHandler?.()
      client.close()
      await socket.close()
      await closeHttpServer(httpServer)
    }
  }).timeout(10_000)

  test('emits to sockets subscribed to a channel and stops after unsubscribe', async ({ assert }) => {
    class ChatChannel extends BaseChannel {
      static pattern = 'chat/:roomId'
    }

    const httpServer = createServer()
    const socket = new SocketService()
    const router = new ChannelRouter()
    router.register(ChatChannel)

    await socket.boot({ httpServer, config: {}, channelRouter: router, logger: new RecordingLogger() })
    const port = await listen(httpServer)
    const firstClient = await connectClient(port)
    const secondClient = await connectClient(port)
    const firstReceived: unknown[] = []
    const secondReceived: unknown[] = []

    listenForEvents(firstClient, 'notice', firstReceived)
    listenForEvents(secondClient, 'notice', secondReceived)

    try {
      const firstSubscribeAck = await sendAndWaitForAck(firstClient, {
        type: 'subscribe',
        channel: 'chat/general',
      })

      const secondSubscribeAck = await sendAndWaitForAck(secondClient, {
        type: 'subscribe',
        channel: 'chat/general',
      })

      assert.equal(firstSubscribeAck.type, 'ack')
      assert.equal(firstSubscribeAck.ok, true)
      assert.equal(secondSubscribeAck.type, 'ack')
      assert.equal(secondSubscribeAck.ok, true)

      socket.to('chat/general').emit('notice', { text: 'hello' })
      await waitFor(() => firstReceived.length === 1 && secondReceived.length === 1)

      const firstUnsubscribeAck = await sendAndWaitForAck(firstClient, {
        type: 'unsubscribe',
        channel: 'chat/general',
      })

      assert.equal(firstUnsubscribeAck.type, 'ack')
      assert.equal(firstUnsubscribeAck.ok, true)

      socket.to('chat/general').emit('notice', { text: 'still here' })
      await waitFor(() => firstReceived.length === 1 && secondReceived.length === 2)

      assert.deepEqual(firstReceived, [{ text: 'hello' }])
      assert.deepEqual(secondReceived, [{ text: 'hello' }, { text: 'still here' }])
    } finally {
      firstClient.close()
      secondClient.close()
      await socket.close()
      await closeHttpServer(httpServer)
    }
  }).timeout(10_000)

  test('closes slow channel broadcast recipients and keeps delivery traces accurate', async ({ assert }) => {
    class ChatChannel extends BaseChannel {
      static pattern = 'chat/:roomId'
    }

    const httpServer = createServer()
    const socket = new SocketService()
    const router = new ChannelRouter()
    const connectedSocketIds: string[] = []
    const traces = collectBroadcastTraces()
    router.register(ChatChannel)

    socket.on('connect', ({ socket: connectedSocket }) => {
      connectedSocketIds.push(connectedSocket.id)
    })

    await socket.boot({
      httpServer,
      config: { websocket: { maxBufferedAmount: 1024 } },
      channelRouter: router,
      logger: new RecordingLogger(),
    })
    const port = await listen(httpServer)
    const slowClient = await connectClient(port)
    const healthyClient = await connectClient(port)
    const slowReceived: unknown[] = []
    const healthyReceived: unknown[] = []

    listenForEvents(slowClient, 'notice', slowReceived)
    listenForEvents(healthyClient, 'notice', healthyReceived)

    try {
      await sendAndWaitForAck(slowClient, {
        type: 'subscribe',
        channel: 'chat/general',
      })
      await sendAndWaitForAck(healthyClient, {
        type: 'subscribe',
        channel: 'chat/general',
      })
      await waitFor(() => connectedSocketIds.length === 2)

      setBufferedAmount(present(socket.getSocket(connectedSocketIds[0])).raw.connection, 1025)
      const slowClose = waitForClose(slowClient)

      socket.to('chat/general').emit('notice', { text: 'hello' })

      await waitFor(() => healthyReceived.length === 1)
      const closed = await slowClose

      assert.equal(closed.code, 1008)
      assert.equal(closed.reason, 'Socket outbound buffer limit exceeded')
      assert.deepEqual(slowReceived, [])
      assert.deepEqual(healthyReceived, [{ text: 'hello' }])
      assert.equal(traces.messages.at(-1)?.delivered, 1)
    } finally {
      traces.unsubscribe()
      slowClient.close()
      healthyClient.close()
      await socket.close()
      await closeHttpServer(httpServer)
    }
  }).timeout(10_000)

  test('closes slow global broadcast recipients', async ({ assert }) => {
    const httpServer = createServer()
    const socket = new SocketService()
    const connectedSocketIds: string[] = []

    socket.on('connect', ({ socket: connectedSocket }) => {
      connectedSocketIds.push(connectedSocket.id)
    })

    await socket.boot({
      httpServer,
      config: { websocket: { maxBufferedAmount: 1024 } },
      channelRouter: new ChannelRouter(),
      logger: new RecordingLogger(),
    })
    const port = await listen(httpServer)
    const slowClient = await connectClient(port)
    const healthyClient = await connectClient(port)
    const slowReceived: unknown[] = []
    const healthyReceived: unknown[] = []

    listenForEvents(slowClient, 'maintenance', slowReceived)
    listenForEvents(healthyClient, 'maintenance', healthyReceived)

    try {
      await waitFor(() => connectedSocketIds.length === 2)
      setBufferedAmount(present(socket.getSocket(connectedSocketIds[0])).raw.connection, 1025)
      const slowClose = waitForClose(slowClient)

      socket.broadcast('maintenance', { active: true })

      await waitFor(() => healthyReceived.length === 1)
      const closed = await slowClose

      assert.equal(closed.code, 1008)
      assert.equal(closed.reason, 'Socket outbound buffer limit exceeded')
      assert.deepEqual(slowReceived, [])
      assert.deepEqual(healthyReceived, [{ active: true }])
    } finally {
      slowClient.close()
      healthyClient.close()
      await socket.close()
      await closeHttpServer(httpServer)
    }
  }).timeout(10_000)

  test('closes slow sockets when emitting directly to a socket', async ({ assert }) => {
    const httpServer = createServer()
    const socket = new SocketService()
    let connectedSocketId: string | undefined

    socket.on('connect', ({ socket: connectedSocket }) => {
      connectedSocketId = connectedSocket.id
    })

    await socket.boot({
      httpServer,
      config: { websocket: { maxBufferedAmount: 1024 } },
      channelRouter: new ChannelRouter(),
      logger: new RecordingLogger(),
    })
    const port = await listen(httpServer)
    const client = await connectClient(port)
    const received: unknown[] = []

    listenForEvents(client, 'direct', received)

    try {
      await waitFor(() => connectedSocketId !== undefined)
      const connectedSocket = present(socket.getSocket(present(connectedSocketId)))
      setBufferedAmount(connectedSocket.raw.connection, 1025)
      const close = waitForClose(client)

      connectedSocket.emit('direct', { ok: true })

      const closed = await close

      assert.equal(closed.code, 1008)
      assert.equal(closed.reason, 'Socket outbound buffer limit exceeded')
      assert.deepEqual(received, [])
    } finally {
      client.close()
      await socket.close()
      await closeHttpServer(httpServer)
    }
  }).timeout(10_000)

  test('releases a slow socket that ignores the close handshake', async ({ assert }) => {
    const httpServer = createServer()
    const socket = new SocketService()
    let connectedSocketId: string | undefined
    let disconnected = false

    socket.on('connect', ({ socket: connectedSocket }) => {
      connectedSocketId = connectedSocket.id
    })
    socket.on('disconnect', () => {
      disconnected = true
    })

    await socket.boot({
      httpServer,
      config: { websocket: { maxBufferedAmount: 1024 } },
      channelRouter: new ChannelRouter(),
      logger: new RecordingLogger(),
    })
    const port = await listen(httpServer)
    const client = await connectRawWebSocket(port)

    try {
      await waitFor(() => connectedSocketId !== undefined)
      const connectedSocket = present(socket.getSocket(present(connectedSocketId)))
      setBufferedAmount(connectedSocket.raw.connection, 1025)

      connectedSocket.emit('direct', { ok: true })

      await waitFor(() => disconnected, 1000)
      assert.equal(socket.connectionsCount, 0)
    } finally {
      client.destroy()
      await socket.close()
      await closeHttpServer(httpServer)
    }
  })

  test('applies outbound backpressure to channel acknowledgements', async ({ assert }) => {
    class ChatChannel extends BaseChannel {
      static pattern = 'chat/:roomId'

      @onMessage('reply')
      reply() {
        return { ok: true }
      }
    }

    const httpServer = createServer()
    const socket = new SocketService()
    const router = new ChannelRouter()
    let connectedSocketId: string | undefined
    router.register(ChatChannel)
    socket.on('connect', ({ socket: connectedSocket }) => {
      connectedSocketId = connectedSocket.id
    })
    await socket.boot({
      httpServer,
      config: { websocket: { maxBufferedAmount: 1024 } },
      channelRouter: router,
      logger: new RecordingLogger(),
    })
    const port = await listen(httpServer)
    const client = await connectClient(port)

    try {
      const ack = await sendAndWaitForAck(client, { type: 'subscribe', channel: 'chat/general' })
      assert.equal(ack.ok, true)
      setBufferedAmount(present(socket.getSocket(present(connectedSocketId))).raw.connection, 1025)
      const close = waitForClose(client)

      client.send(
        JSON.stringify({
          id: 'slow-ack',
          type: 'message',
          channel: 'chat/general',
          event: 'reply',
        }),
      )

      const closed = await close
      assert.equal(closed.code, 1008)
      assert.equal(closed.reason, 'Socket outbound buffer limit exceeded')
    } finally {
      client.close()
      await socket.close()
      await closeHttpServer(httpServer)
    }
  }).timeout(10_000)

  test('answers an oversized acknowledgement with an error ack', async ({ assert }) => {
    class ChatChannel extends BaseChannel {
      static pattern = 'chat/:roomId'

      @onMessage('reply')
      reply(_socket: unknown, size: number) {
        return { content: 'x'.repeat(size) }
      }
    }

    const httpServer = createServer()
    const socket = new SocketService()
    const router = new ChannelRouter()
    const logger = new RecordingLogger()
    router.register(ChatChannel)
    await socket.boot({ httpServer, config: { websocket: { maxOutboundPayload: 256 } }, channelRouter: router, logger })
    const clientPort = await listen(httpServer)
    const client = await connectClient(clientPort)

    try {
      await sendAndWaitForAck(client, { type: 'subscribe', channel: 'chat/general' })

      const oversized = await sendAndWaitForAck(client, {
        type: 'message',
        channel: 'chat/general',
        event: 'reply',
        data: 1024,
      })

      const small = await sendAndWaitForAck(client, {
        type: 'message',
        channel: 'chat/general',
        event: 'reply',
        data: 8,
      })

      assert.deepInclude(oversized, { type: 'ack', ok: false, error: 'Response too big' })
      assert.isTrue(small.ok)
      assert.equal(client.readyState, WebSocket.OPEN)
      assert.lengthOf(logger.warnings, 1)
      assert.match(String(logger.warnings[0][0]), /maxOutboundPayload/)

      // A long request id makes even the error ack too big to send.
      const closed = waitForClose(client)
      client.send(
        JSON.stringify({
          id: 'i'.repeat(220),
          type: 'message',
          channel: 'chat/general',
          event: 'reply',
          data: 1024,
        }),
      )
      const closeEvent = await closed
      assert.deepEqual(closeEvent, { code: 1009, reason: 'Socket outbound message too big' })
    } finally {
      client.close()
      await socket.close()
      await closeHttpServer(httpServer)
    }
  })

  test('rolls back a subscription whose acknowledgement is too big', async ({ assert }) => {
    const hooks: string[] = []

    class RoomChannel extends BaseChannel {
      static pattern = 'presence/:roomId'
      static options = { presence: true }

      getPresenceInfo(socket: { id: string }) {
        return { id: socket.id, data: { bio: 'x'.repeat(600) } }
      }

      async onJoin() {
        hooks.push('join')
      }

      async onMemberJoin() {
        hooks.push('memberJoin')
      }

      async onMemberLeave() {
        hooks.push('memberLeave')
      }

      async onLeave() {
        hooks.push('leave')
      }
    }

    const httpServer = createServer()
    const socket = new SocketService()
    const router = new ChannelRouter()
    const presence = new PresenceManager()
    const events: unknown[] = []
    router.register(RoomChannel)
    socket.setPresenceManager(presence)
    await socket.boot({
      httpServer,
      config: { websocket: { maxOutboundPayload: 256 } },
      channelRouter: router,
      logger: new RecordingLogger(),
    })
    const clientPort = await listen(httpServer)
    const client = await connectClient(clientPort)
    client.on('message', (raw) => {
      const frame = JSON.parse(raw.toString())

      if (frame.type === 'event' && frame.event === 'ping') {
        events.push(frame)
      }
    })

    try {
      const ack = await sendAndWaitForAck(client, { type: 'subscribe', channel: 'presence/a' })
      socket.to('presence/a').emit('ping', null)
      await sleep(50)

      assert.deepInclude(ack, { type: 'ack', ok: false, error: 'Response too big' })
      assert.deepEqual(hooks, ['memberJoin', 'join', 'memberLeave', 'leave'])
      assert.equal(socket.health().channels, 0)
      const count = await presence.count('presence/a')
      assert.equal(count, 0)
      assert.deepEqual(events, [])
      assert.equal(client.readyState, WebSocket.OPEN)
    } finally {
      client.close()
      await socket.close()
      await closeHttpServer(httpServer)
    }
  })

  test('acknowledges a too big subscription once its leave hooks finish', async ({ assert }) => {
    const leaveStarted = Promise.withResolvers<void>()
    const releaseLeave = Promise.withResolvers<void>()
    const events: string[] = []

    class RoomChannel extends BaseChannel {
      static pattern = 'presence/:roomId'
      static options = { presence: true }

      getPresenceInfo(socket: { id: string }) {
        return { id: socket.id, data: { bio: 'x'.repeat(600) } }
      }

      async onLeave() {
        leaveStarted.resolve()
        await releaseLeave.promise
        events.push('leave:done')
      }
    }

    const httpServer = createServer()
    const socket = new SocketService()
    const router = new ChannelRouter()
    const presence = new PresenceManager()
    router.register(RoomChannel)
    socket.setPresenceManager(presence)
    await socket.boot({
      httpServer,
      config: { websocket: { maxOutboundPayload: 256 } },
      channelRouter: router,
      logger: new RecordingLogger(),
    })
    const clientPort = await listen(httpServer)
    const client = await connectClient(clientPort)

    try {
      const ack = sendAndWaitForAck(client, { type: 'subscribe', channel: 'presence/a' }).then((frame) => {
        events.push('ack')

        return frame
      })

      await leaveStarted.promise
      // The subscription is already rolled back while its onLeave runs.
      assert.equal(socket.health().channels, 0)
      const count = await presence.count('presence/a')
      assert.equal(count, 0)
      await sleep(20)
      assert.deepEqual(events, [])

      releaseLeave.resolve()
      const ackFrame = await ack
      assert.deepInclude(ackFrame, { type: 'ack', ok: false, error: 'Response too big' })
      assert.deepEqual(events, ['leave:done', 'ack'])
    } finally {
      releaseLeave.resolve()
      client.close()
      await socket.close()
      await closeHttpServer(httpServer)
    }
  })

  test('runs a rolled-back subscription leave before the resubscribe joins ({kind})')
    .with([{ kind: 'presence' as const }, { kind: 'channel' as const }])
    .run(async ({ assert }, { kind }) => {
      const leaveStarted = Promise.withResolvers<void>()
      const releaseLeave = Promise.withResolvers<void>()
      const events: string[] = []
      const joinedSockets = new Set<string>()
      let joins = 0
      // Only the first subscribe answers with an acknowledgement too big to send.
      const payload = () => ({ bio: joins === 0 ? 'x'.repeat(600) : 'small' })

      class RoomChannel extends BaseChannel {
        static pattern = 'room/:roomId'
        static options = { presence: kind === 'presence' }
        static middlewares = [
          async (ctx: { setPresenceData(data: unknown): void }, next: () => Promise<void>) => {
            if (kind === 'channel') {
              ctx.setPresenceData(payload())
            }

            await next()
          },
        ]

        getPresenceInfo(socket: { id: string }) {
          return { id: socket.id, data: payload() }
        }

        async onJoin(socket: { id: string }) {
          joins++
          events.push('join')
          joinedSockets.add(socket.id)
        }

        async onLeave(socket: { id: string }) {
          events.push('leave:start')

          if (events.filter((event) => event === 'leave:start').length === 1) {
            leaveStarted.resolve()
            await releaseLeave.promise
          }

          joinedSockets.delete(socket.id)
          events.push('leave:done')
        }
      }

      const httpServer = createServer()
      const socket = new SocketService()
      const router = new ChannelRouter()
      router.register(RoomChannel)
      socket.setPresenceManager(new PresenceManager())
      await socket.boot({
        httpServer,
        config: { websocket: { maxOutboundPayload: 256 } },
        channelRouter: router,
        logger: new RecordingLogger(),
      })
      const clientPort = await listen(httpServer)
      const client = await connectClient(clientPort)

      try {
        const rejected = sendAndWaitForAck(client, { type: 'subscribe', channel: 'room/a' })
        await leaveStarted.promise
        const resubscribed = sendAndWaitForAck(client, { type: 'subscribe', channel: 'room/a' })
        await sleep(20)
        releaseLeave.resolve()

        const rejectedAck = await rejected
        assert.deepInclude(rejectedAck, { ok: false, error: 'Response too big' })
        const resubscribedAck = await resubscribed
        assert.isTrue(resubscribedAck.ok)
        assert.deepEqual(events, ['join', 'leave:start', 'leave:done', 'join'])
        assert.equal(joinedSockets.size, 1)
        assert.equal(socket.health().channels, 1)
      } finally {
        releaseLeave.resolve()
        client.close()
        await socket.close()
        await closeHttpServer(httpServer)
      }
    })

  test('sends text broadcasts up to the UTF-8 byte limit and drops larger frames', async ({ assert }) => {
    class ChatChannel extends BaseChannel {
      static pattern = 'chat/:roomId'
    }

    const httpServer = createServer()
    const socket = new SocketService()
    const router = new ChannelRouter()
    const logger = new RecordingLogger()
    router.register(ChatChannel)
    await socket.boot({ httpServer, config: { websocket: { maxOutboundPayload: 256 } }, channelRouter: router, logger })
    const port = await listen(httpServer)
    const first = await connectClient(port)
    const second = await connectClient(port)

    const received = [first, second].map((client) => {
      const notices: { binary: boolean; body: string }[] = []
      client.on('message', (raw, binary) => {
        const frame = JSON.parse(raw.toString())

        if (frame.event === 'notice') {
          notices.push({ binary, body: frame.data.body })
        }
      })

      return notices
    })

    try {
      await sendAndWaitForAck(first, { type: 'subscribe', channel: 'chat/general' })
      await sendAndWaitForAck(second, { type: 'subscribe', channel: 'chat/general' })

      // Channel and global envelopes take 77 and 52 bytes respectively.
      const channel = 'é'.repeat(89) + '!'
      const global = '😀'.repeat(51)
      socket.to('chat/general').emit('notice', { body: channel + '!' })
      socket.broadcast('notice', { body: global + '!' })
      socket.to('chat/general').emit('notice', { body: channel })
      socket.broadcast('notice', { body: global })
      await waitFor(() => received.every((notices) => notices.length >= 2))

      for (const notices of received) {
        assert.deepEqual(notices, [
          { binary: false, body: channel },
          { binary: false, body: global },
        ])
      }

      assert.equal(first.readyState, WebSocket.OPEN)
      assert.equal(second.readyState, WebSocket.OPEN)
      assert.lengthOf(logger.warnings, 2)
    } finally {
      first.close()
      second.close()
      await socket.close()
      await closeHttpServer(httpServer)
    }
  })
  test('does not publish a broadcast before validating its WebSocket frame', async ({ assert }) => {
    const driver = memory()()
    const publish = driver.publish.bind(driver)
    let publishCalls = 0
    driver.publish = (async (...args: Parameters<typeof publish>) => {
      publishCalls += 1

      return publish(...args)
    }) as typeof driver.publish

    const httpServer = createServer()
    const socket = new SocketService()
    await socket.boot({
      httpServer,
      config: {
        transport: {
          driver: () => driver,
          channel: `socket:test:${randomUUID()}`,
        },
      },
      channelRouter: new ChannelRouter(),
      logger: new RecordingLogger(),
    })

    try {
      assert.throws(() => socket.broadcast('invalid', { counter: 1n }), 'Do not know how to serialize a BigInt')
      await sleep(25)
      assert.equal(publishCalls, 0)
    } finally {
      await socket.close()
      await closeHttpServer(httpServer)
    }
  })

  test('announces the presence snapshot taken after a slow onJoin', async ({ assert }) => {
    const joinStarted = Promise.withResolvers<void>()
    const releaseJoin = Promise.withResolvers<void>()
    let blockJoin = false

    class RoomChannel extends BaseChannel {
      static pattern = 'presence/:roomId'
      static options = { presence: true }

      getPresenceInfo(socket: { id: string }) {
        return { id: socket.id, data: {} }
      }

      async onJoin() {
        if (!blockJoin) {
          return
        }

        joinStarted.resolve()
        await releaseJoin.promise
      }
    }

    const httpServer = createServer()
    const socket = new SocketService()
    const router = new ChannelRouter()
    const connectedIds: string[] = []
    router.register(RoomChannel)
    socket.setPresenceManager(new PresenceManager())
    socket.on('connect', ({ socket: connected }) => {
      connectedIds.push(connected.id)
    })

    await socket.boot({ httpServer, config: {}, channelRouter: router, logger: new RecordingLogger() })
    const port = await listen(httpServer)
    // Connect one at a time so connectedIds follows the client order.
    const observer = await connectClient(port)
    await waitFor(() => connectedIds.length === 1)
    const leaver = await connectClient(port)
    await waitFor(() => connectedIds.length === 2)
    const newcomer = await connectClient(port)
    const updates: string[][] = []
    observer.on('message', (raw) => {
      const frame = JSON.parse(raw.toString())

      if (frame.type === 'event' && frame.event === 'presence:update') {
        updates.push(frame.data.users.map((user: { id: string }) => user.id))
      }
    })

    try {
      await waitFor(() => connectedIds.length === 3)
      const [observerId, leaverId, newcomerId] = connectedIds
      await sendAndWaitForAck(observer, { type: 'subscribe', channel: 'presence/a' })
      await sendAndWaitForAck(leaver, { type: 'subscribe', channel: 'presence/a' })

      blockJoin = true
      const ack = waitForFrame(newcomer, (frame) => frame.id === 'join', 2000)
      newcomer.send(JSON.stringify({ id: 'join', type: 'subscribe', channel: 'presence/a' }))
      await joinStarted.promise

      leaver.close()
      await waitFor(() => !socket.getSocket(leaverId))
      releaseJoin.resolve()
      const joinedAck = await ack
      const joined = presenceFromAck(joinedAck, 'presence/a')
      await sleep(50)

      // Members joining in the same millisecond are ordered by random socket id.
      const expected = [observerId, newcomerId].sort()
      assert.deepEqual(joined.users.map((user) => user.id).sort(), expected)
      assert.deepEqual(updates.at(-1)?.sort(), expected)
    } finally {
      releaseJoin.resolve()
      observer.terminate()
      leaver.terminate()
      newcomer.terminate()
      await socket.close()
      await closeHttpServer(httpServer)
    }
  })

  test('announces a remote leave that happened during a slow onJoin', async ({ assert }) => {
    const joinStarted = Promise.withResolvers<void>()
    const releaseJoin = Promise.withResolvers<void>()
    let blockJoin = false

    class RoomChannel extends BaseChannel {
      static pattern = 'presence/:roomId'
      static options = { presence: true }

      getPresenceInfo(socket: { id: string }) {
        return { id: socket.id, data: {} }
      }

      async onJoin() {
        if (!blockJoin) {
          return
        }

        joinStarted.resolve()
        await releaseJoin.promise
      }
    }

    const transport = { ...makeTransportConfig(), presenceTimeout: 20 }
    const localHttpServer = createServer()
    const remoteHttpServer = createServer()
    const local = new SocketService()
    const remote = new SocketService()
    const localRouter = new ChannelRouter()
    const remoteRouter = new ChannelRouter()
    const connectedIds: string[] = []
    localRouter.register(RoomChannel)
    remoteRouter.register(RoomChannel)
    local.setPresenceManager(new PresenceManager())
    remote.setPresenceManager(new PresenceManager())
    local.on('connect', ({ socket: connected }) => {
      connectedIds.push(connected.id)
    })
    remote.on('connect', ({ socket: connected }) => {
      connectedIds.push(connected.id)
    })

    await local.boot({
      httpServer: localHttpServer,
      config: { transport },
      channelRouter: localRouter,
      logger: new RecordingLogger(),
    })
    await remote.boot({
      httpServer: remoteHttpServer,
      config: { transport },
      channelRouter: remoteRouter,
      logger: new RecordingLogger(),
    })
    const localPort = await listen(localHttpServer)
    const remotePort = await listen(remoteHttpServer)
    const observer = await connectClient(localPort)
    await waitFor(() => connectedIds.length === 1)
    const leaver = await connectClient(remotePort)
    await waitFor(() => connectedIds.length === 2)
    const newcomer = await connectClient(localPort)
    const updates: string[][] = []
    observer.on('message', (raw) => {
      const frame = JSON.parse(raw.toString())

      if (frame.type === 'event' && frame.event === 'presence:update') {
        updates.push(frame.data.users.map((user: { id: string }) => user.id))
      }
    })

    try {
      await waitFor(() => connectedIds.length === 3)
      const [observerId, leaverId, newcomerId] = connectedIds
      await sendAndWaitForAck(observer, { type: 'subscribe', channel: 'presence/a' })
      await sendAndWaitForAck(leaver, { type: 'subscribe', channel: 'presence/a' })
      await waitFor(() => updates.at(-1)?.includes(leaverId) === true)

      blockJoin = true
      const ack = waitForFrame(newcomer, (frame) => frame.id === 'join', 2000)
      newcomer.send(JSON.stringify({ id: 'join', type: 'subscribe', channel: 'presence/a' }))
      await joinStarted.promise

      leaver.close()
      await waitFor(() => updates.at(-1)?.includes(leaverId) === false)
      releaseJoin.resolve()
      const joinedAck = await ack
      const joined = presenceFromAck(joinedAck, 'presence/a')
      await sleep(50)

      // Members joining in the same millisecond are ordered by random socket id.
      const expected = [observerId, newcomerId].sort()
      assert.deepEqual(joined.users.map((user) => user.id).sort(), expected)
      assert.deepEqual(updates.at(-1)?.sort(), expected)
    } finally {
      releaseJoin.resolve()
      observer.terminate()
      leaver.terminate()
      newcomer.terminate()
      await local.close()
      await remote.close()
      await closeHttpServer(localHttpServer)
      await closeHttpServer(remoteHttpServer)
    }
  }).timeout(10_000)

  test('coordinates concurrent presence joins without serializing distributed snapshots', async ({ assert }) => {
    class PresenceChannel extends BaseChannel {
      static pattern = 'presence/:roomId'
      static options = { presence: true }

      getPresenceInfo(socket: { id: string }) {
        return { id: socket.id, data: { name: socket.id } }
      }
    }

    const firstSnapshot = Promise.withResolvers<void>()
    const pendingSnapshots: Array<() => void> = []
    let releaseImmediately = false
    const presence = new PresenceManager()
    presence.setSocketFetcher((channel) => {
      if (releaseImmediately) {
        return Promise.resolve(presence.getLocalSockets(channel))
      }

      return new Promise((resolve) => {
        pendingSnapshots.push(() => resolve(presence.getLocalSockets(channel)))
        firstSnapshot.resolve()
      })
    })

    const httpServer = createServer()
    const socket = new SocketService()
    const router = new ChannelRouter()
    router.register(PresenceChannel)
    socket.setPresenceManager(presence)
    await socket.boot({ httpServer, config: {}, channelRouter: router, logger: new RecordingLogger() })
    const port = await listen(httpServer)
    const clients = await Promise.all(Array.from({ length: 5 }, () => connectClient(port)))

    const subscriptions = clients.map((client) =>
      sendAndWaitForAck(client, { type: 'subscribe', channel: 'presence/general' }),
    )

    try {
      await firstSnapshot.promise

      for (let turn = 0; turn < 10; turn++) {
        await new Promise<void>((resolve) => setImmediate(resolve))
      }

      const snapshotsStartedTogether = pendingSnapshots.length
      releaseImmediately = true
      pendingSnapshots.splice(0).forEach((release) => release())
      const acknowledgements = await Promise.all(subscriptions)

      assert.equal(snapshotsStartedTogether, 5)
      assert.isTrue(acknowledgements.every((ack) => ack.ok))
      assert.equal(socket.health().channels, 1)
    } finally {
      releaseImmediately = true
      pendingSnapshots.splice(0).forEach((release) => release())
      await Promise.allSettled(subscriptions)
      clients.forEach((client) => client.close())
      await socket.close()
      await closeHttpServer(httpServer)
    }
  }).timeout(10_000)

  test('synchronizes channel broadcasts across socket instances', async ({ assert }) => {
    class ChatChannel extends BaseChannel {
      static pattern = 'chat/:roomId'
    }

    const transport = makeTransportConfig()
    const firstHttpServer = createServer()
    const secondHttpServer = createServer()
    const firstSocket = new SocketService()
    const secondSocket = new SocketService()
    const firstRouter = new ChannelRouter()
    const secondRouter = new ChannelRouter()
    firstRouter.register(ChatChannel)
    secondRouter.register(ChatChannel)

    await firstSocket.boot({
      httpServer: firstHttpServer,
      config: { transport },
      channelRouter: firstRouter,
      logger: new RecordingLogger(),
    })
    await secondSocket.boot({
      httpServer: secondHttpServer,
      config: { transport },
      channelRouter: secondRouter,
      logger: new RecordingLogger(),
    })
    const firstPort = await listen(firstHttpServer)
    const secondPort = await listen(secondHttpServer)
    const firstClient = await connectClient(firstPort)
    const secondClient = await connectClient(secondPort)
    const firstReceived: unknown[] = []
    const secondReceived: unknown[] = []

    listenForEvents(firstClient, 'notice', firstReceived)
    listenForEvents(secondClient, 'notice', secondReceived)

    try {
      await sendAndWaitForAck(firstClient, {
        type: 'subscribe',
        channel: 'chat/general',
      })
      await sendAndWaitForAck(secondClient, {
        type: 'subscribe',
        channel: 'chat/general',
      })

      firstSocket.to('chat/general').emit('notice', { text: 'hello cluster' })

      await waitFor(() => firstReceived.length === 1 && secondReceived.length === 1)

      assert.deepEqual(firstReceived, [{ text: 'hello cluster' }])
      assert.deepEqual(secondReceived, [{ text: 'hello cluster' }])
    } finally {
      firstClient.close()
      secondClient.close()
      await firstSocket.close()
      await secondSocket.close()
      await closeHttpServer(firstHttpServer)
      await closeHttpServer(secondHttpServer)
    }
  }).timeout(10_000)

  test('synchronizes channel broadcasts with exclusions across socket instances', async ({ assert }) => {
    class ChatChannel extends BaseChannel {
      static pattern = 'chat/:roomId'
    }

    const transport = makeTransportConfig()
    const firstHttpServer = createServer()
    const secondHttpServer = createServer()
    const firstSocket = new SocketService()
    const secondSocket = new SocketService()
    const firstRouter = new ChannelRouter()
    const secondRouter = new ChannelRouter()
    let secondSocketId: string | undefined
    firstRouter.register(ChatChannel)
    secondRouter.register(ChatChannel)

    secondSocket.on('connect', ({ socket }) => {
      secondSocketId = socket.id
    })

    await firstSocket.boot({
      httpServer: firstHttpServer,
      config: { transport },
      channelRouter: firstRouter,
      logger: new RecordingLogger(),
    })
    await secondSocket.boot({
      httpServer: secondHttpServer,
      config: { transport },
      channelRouter: secondRouter,
      logger: new RecordingLogger(),
    })
    const firstPort = await listen(firstHttpServer)
    const secondPort = await listen(secondHttpServer)
    const firstClient = await connectClient(firstPort)
    const secondClient = await connectClient(secondPort)
    const firstReceived: unknown[] = []
    const secondReceived: unknown[] = []

    listenForEvents(firstClient, 'notice', firstReceived)
    listenForEvents(secondClient, 'notice', secondReceived)

    try {
      await sendAndWaitForAck(firstClient, {
        type: 'subscribe',
        channel: 'chat/general',
      })
      await sendAndWaitForAck(secondClient, {
        type: 'subscribe',
        channel: 'chat/general',
      })
      await waitFor(() => secondSocketId !== undefined)

      firstSocket.to('chat/general').except(present(secondSocketId)).emit('notice', { text: 'filtered' })
      await waitFor(() => firstReceived.length === 1)
      await sleep(75)

      assert.deepEqual(firstReceived, [{ text: 'filtered' }])
      assert.lengthOf(secondReceived, 0)
    } finally {
      firstClient.close()
      secondClient.close()
      await firstSocket.close()
      await secondSocket.close()
      await closeHttpServer(firstHttpServer)
      await closeHttpServer(secondHttpServer)
    }
  }).timeout(10_000)

  test('synchronizes global broadcasts across socket instances', async ({ assert }) => {
    const transport = makeTransportConfig()
    const firstHttpServer = createServer()
    const secondHttpServer = createServer()
    const firstSocket = new SocketService()
    const secondSocket = new SocketService()

    await firstSocket.boot({
      httpServer: firstHttpServer,
      config: { transport },
      channelRouter: new ChannelRouter(),
      logger: new RecordingLogger(),
    })
    await secondSocket.boot({
      httpServer: secondHttpServer,
      config: { transport },
      channelRouter: new ChannelRouter(),
      logger: new RecordingLogger(),
    })
    const firstPort = await listen(firstHttpServer)
    const secondPort = await listen(secondHttpServer)
    const firstClient = await connectClient(firstPort)
    const secondClient = await connectClient(secondPort)
    const firstReceived: unknown[] = []
    const secondReceived: unknown[] = []

    listenForEvents(firstClient, 'maintenance', firstReceived)
    listenForEvents(secondClient, 'maintenance', secondReceived)

    try {
      firstSocket.broadcast('maintenance', { active: true })

      await waitFor(() => firstReceived.length === 1 && secondReceived.length === 1)

      assert.deepEqual(firstReceived, [{ active: true }])
      assert.deepEqual(secondReceived, [{ active: true }])
    } finally {
      firstClient.close()
      secondClient.close()
      await firstSocket.close()
      await secondSocket.close()
      await closeHttpServer(firstHttpServer)
      await closeHttpServer(secondHttpServer)
    }
  }).timeout(10_000)

  test('synchronizes presence snapshots across socket instances', async ({ assert }) => {
    class PresenceChannel extends BaseChannel {
      static pattern = 'presence/:roomId'
      static options = { presence: true }

      getPresenceInfo(socket: { id: string }) {
        return {
          id: socket.id,
          data: {
            name: socket.id,
            activity: {
              lastSeen: new Date('2026-07-31T12:00:00.000Z'),
            },
          },
        }
      }
    }

    const transport = makeTransportConfig()
    transport.presenceTimeout = 20
    const firstHttpServer = createServer()
    const secondHttpServer = createServer()
    const firstSocket = new SocketService()
    const secondSocket = new SocketService()
    const firstPresence = new PresenceManager()
    const secondPresence = new PresenceManager()
    const firstRouter = new ChannelRouter()
    const secondRouter = new ChannelRouter()
    firstRouter.register(PresenceChannel)
    secondRouter.register(PresenceChannel)
    firstSocket.setPresenceManager(firstPresence)
    secondSocket.setPresenceManager(secondPresence)

    await firstSocket.boot({
      httpServer: firstHttpServer,
      config: { transport },
      channelRouter: firstRouter,
      logger: new RecordingLogger(),
    })
    await secondSocket.boot({
      httpServer: secondHttpServer,
      config: { transport },
      channelRouter: secondRouter,
      logger: new RecordingLogger(),
    })
    const firstPort = await listen(firstHttpServer)
    const secondPort = await listen(secondHttpServer)
    const firstClient = await connectClient(firstPort)
    const secondClient = await connectClient(secondPort)
    const firstUpdates: unknown[] = []

    listenForEvents(firstClient, 'presence:update', firstUpdates)

    try {
      const firstAck = await sendAndWaitForAck(firstClient, {
        type: 'subscribe',
        channel: 'presence/general',
      })

      assert.equal(presenceFromAck(firstAck).count, 1)

      const secondAck = await sendAndWaitForAck(secondClient, {
        type: 'subscribe',
        channel: 'presence/general',
      })

      await waitFor(() => firstUpdates.length === 1)

      const secondPresenceAck = presenceFromAck(secondAck)
      const joinUpdate = readPresence(firstUpdates[0])

      assert.equal(secondPresenceAck.count, 2)
      assert.deepEqual(secondPresenceAck.users[0].activity, {
        lastSeen: '2026-07-31T12:00:00.000Z',
      })
      assert.equal(joinUpdate.count, 2)
      assert.deepEqual(joinUpdate.users[0].activity, {
        lastSeen: '2026-07-31T12:00:00.000Z',
      })

      await sendAndWaitForAck(secondClient, {
        type: 'unsubscribe',
        channel: 'presence/general',
      })

      await waitFor(() => firstUpdates.length === 2)

      assert.equal(readPresence(firstUpdates[1]).count, 1)
    } finally {
      firstClient.close()
      secondClient.close()
      await firstSocket.close()
      await secondSocket.close()
      await closeHttpServer(firstHttpServer)
      await closeHttpServer(secondHttpServer)
    }
  }).timeout(10_000)
})
