import { createServer, type Server as HttpServer } from 'node:http'
import { test } from '@japa/runner'
import { WebSocket, WebSocketServer } from 'ws'
import { BaseChannel } from '../src/base_channel.js'
import { ChannelRouter } from '../src/channel_router.js'
import { resolveChannel, Socket as ClientSocket } from '../src/client/socket.js'
import { SERVICE_RESTART_CODE, type ServerProtocolMessage } from '../src/shared_types.js'
import { SocketService } from './helpers/socket_service.js'
import type { ChannelAck, PresenceData } from '../src/client/types.js'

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

async function closeWsServer(wsServer: WebSocketServer): Promise<void> {
  for (const client of wsServer.clients) {
    client.terminate()
  }

  await new Promise<void>((resolve) => {
    wsServer.close(() => resolve())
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

interface SubscribeReply {
  ok(data?: Record<string, unknown>): void
  fail(error: string): void
  close(): void
}

function createSocketServer(
  httpServer: HttpServer,
  onSubscribe: (channelName: string, reply: SubscribeReply) => void,
  onMessage?: (event: string) => ChannelAck,
  onWhisper?: (message: Record<string, unknown>) => void,
) {
  const wsServer = new WebSocketServer({ server: httpServer, path: '/socket' })

  wsServer.on('connection', (socket) => {
    socket.on('message', (raw) => {
      const message = JSON.parse(raw.toString())

      if (message.type === 'subscribe') {
        onSubscribe(message.channel, {
          ok(data) {
            socket.send(JSON.stringify({ id: message.id, type: 'ack', ok: true, data }))
          },
          fail(error) {
            socket.send(JSON.stringify({ id: message.id, type: 'ack', ok: false, error }))
          },
          close() {
            socket.close()
          },
        })
      }

      if (message.type === 'message') {
        socket.send(
          JSON.stringify({
            id: message.id,
            type: 'ack',
            ...(onMessage?.(message.event) ?? { ok: true }),
          }),
        )
      }

      if (message.type === 'whisper') {
        onWhisper?.(message)
        socket.send(JSON.stringify({ id: message.id, type: 'ack', ok: true }))
      }

      if (message.type === 'unsubscribe') {
        socket.send(JSON.stringify({ id: message.id, type: 'ack', ok: true }))
      }
    })
  })

  return wsServer
}

function broadcastChannelEvent(wsServer: WebSocketServer, channel: string, event: string, data: unknown) {
  for (const client of wsServer.clients) {
    if (client.readyState === WebSocket.OPEN) {
      client.send(JSON.stringify({ type: 'event', channel, event, data }))
    }
  }
}

function mockWebSockets(cleanup: (restore: () => void) => void) {
  const sockets: FakeBrowserWebSocket[] = []
  const runtime = globalThis as unknown as { WebSocket: unknown }
  const original = runtime.WebSocket

  class FakeBrowserWebSocket extends EventTarget {
    static readonly OPEN = 1
    readyState = FakeBrowserWebSocket.OPEN
    requests: { id: string; type: string }[] = []

    constructor(readonly url: string) {
      super()
      sockets.push(this)
    }

    close(): void {}
    send(raw: string) {
      this.requests.push(JSON.parse(raw))
    }

    receive(frame: ServerProtocolMessage) {
      this.dispatchEvent(new MessageEvent('message', { data: JSON.stringify(frame) }))
    }
  }

  runtime.WebSocket = FakeBrowserWebSocket
  cleanup(() => {
    runtime.WebSocket = original
  })

  return sockets
}

test.group('client socket', () => {
  test('preserves websocket URL schemes and rejects unsupported protocols', async ({ assert, cleanup }) => {
    const sockets = mockWebSockets(cleanup)

    for (const [url, expected] of [
      ['http://example.com', 'ws://example.com/custom'],
      ['https://example.com', 'wss://example.com/custom'],
      ['ws://example.com', 'ws://example.com/custom'],
      ['wss://example.com', 'wss://example.com/custom'],
      ['https://example.com/original?token=abc#ignored', 'wss://example.com/custom?token=abc'],
    ]) {
      const client = new ClientSocket({ url, path: '/custom', autoReconnect: false })
      const connection = client.connect()
      sockets.at(-1)!.dispatchEvent(new Event('open'))
      await connection
      client.disconnect()
      assert.equal(sockets.at(-1)!.url, expected)
    }

    const invalidClient = new ClientSocket({ url: 'ftp://example.com', autoReconnect: false })
    await assert.rejects(() => invalidClient.connect(), 'Unsupported socket URL protocol: ftp:')
  })

  test('applies subscribe presence before the next frame in the same read', async ({ assert, cleanup }) => {
    const sockets = mockWebSockets(cleanup)
    const client = new ClientSocket()
    const connection = client.connect()
    const [ws] = sockets
    ws.dispatchEvent(new Event('open'))
    await connection

    const channel = 'rooms/main'
    const users = ['Ada', 'Bert'].map((id) => ({ id, joinedAt: '2026-06-03T00:00:00.000Z' }))

    const update = {
      type: 'event',
      channel,
      event: 'presence:update',
      data: { channel, users, count: 2 },
    } as const

    const events: string[] = []
    client.on('end', () => events.push('end'))

    const room = client
      .channel(channel)
      .listen('start', () => events.push('start'))
      .here((members) => events.push(`here:${members.length}`))
      .joining((member) => events.push(`joining:${member.id}`))

    const subscribing = room.subscribe()
    ws.receive(update)
    ws.receive({ type: 'event', channel, event: 'start' })
    ws.receive({ type: 'event', event: 'end' })
    ws.receive({
      type: 'ack',
      id: ws.requests[0].id,
      ok: true,
      data: { presenceData: { channel, users: [users[0]], count: 1 } },
    })
    ws.receive(update)
    await subscribing

    assert.deepEqual(events, ['start', 'end', 'here:1', 'joining:Bert', 'here:2'])
    assert.equal(room.count, 2)
  })

  test('keeps channel state apart from global server events with internal names', async ({ assert, cleanup }) => {
    const sockets = mockWebSockets(cleanup)
    const client = new ClientSocket()
    const connection = client.connect()
    const [ws] = sockets
    ws.dispatchEvent(new Event('open'))
    await connection

    const channel = 'rooms/main'
    const users = [{ id: 'Ada', joinedAt: '2026-06-03T00:00:00.000Z' }]
    const starts: unknown[] = []

    const room = client.channel(channel).listen('start', (data) => starts.push(data))
    const subscribing = room.subscribe()
    ws.receive({
      type: 'ack',
      id: ws.requests[0].id,
      ok: true,
      data: { presenceData: { channel, users, count: 1 } },
    })
    await subscribing

    // Forged channel frames go first: a leaked disconnect would deactivate the channel and hide them.
    ws.receive({ type: 'event', event: `channel:${channel}:event`, data: { event: 'start', data: 'forged' } })
    ws.receive({
      type: 'event',
      event: `channel:${channel}:presence:update`,
      data: { channel, users: [], count: 0 },
    })
    ws.receive({ type: 'event', event: 'disconnect', data: 'forged' })

    assert.isTrue(room.active)
    assert.equal(room.count, 1)
    assert.deepEqual(starts, [])
  })

  test('ignores late subscription replies and events after timeout', async ({ assert, cleanup }) => {
    const sockets = mockWebSockets(cleanup)
    const client = new ClientSocket()
    const connection = client.connect()
    const [ws] = sockets
    ws.dispatchEvent(new Event('open'))
    await connection

    const events: string[] = []

    const channel = client
      .channel('chat/general')
      .listen<string>('welcome', (data) => events.push(data))
      .here(() => events.push('presence'))

    const subscribe = channel.subscribe({ timeout: 5 })
    ws.receive({ type: 'event', channel: channel.name, event: 'welcome', data: 'before' })
    await assert.rejects(() => subscribe, 'Subscribe timeout for channel: chat/general')

    ws.receive({ type: 'ack', id: ws.requests[0].id, ok: true })
    ws.receive({ type: 'event', channel: channel.name, event: 'welcome', data: 'late' })
    ws.receive({
      type: 'event',
      channel: channel.name,
      event: 'presence:update',
      data: { channel: channel.name, users: [], count: 0 },
    })
    assert.isFalse(channel.active)
    assert.deepEqual(events, ['before'])
  })

  test('orders timeout compensation before a new subscription generation', async ({ assert }) => {
    class SlowChannel extends BaseChannel {
      static pattern = 'chat/:roomId'

      async onJoin() {
        await new Promise((resolve) => setTimeout(resolve, 100))
      }
    }

    const httpServer = createServer()
    const socketService = new SocketService()
    const serverEvents: string[] = []
    socketService.on('subscribe', () => {
      serverEvents.push('subscribe')
    })
    socketService.on('unsubscribe', () => {
      serverEvents.push('unsubscribe')
    })
    const router = new ChannelRouter()
    router.register(SlowChannel)
    await socketService.boot({ httpServer, config: {}, channelRouter: router, logger: { warn() {}, info() {} } as any })
    const port = await listen(httpServer)

    const client = new ClientSocket({
      url: `http://127.0.0.1:${port}`,
      autoReconnect: false,
    })

    try {
      await client.connect()
      const channel = client.channel('chat/general')
      await assert.rejects(() => channel.subscribe({ timeout: 10 }), 'Subscribe timeout for channel: chat/general')

      await channel.subscribe()
      await waitFor(() => serverEvents.length === 3)

      assert.deepEqual(serverEvents, ['subscribe', 'unsubscribe', 'subscribe'])
      assert.equal(socketService.health().channels, 1)
      assert.isTrue(channel.active)

      await channel.unsubscribe()

      assert.deepEqual(serverEvents, ['subscribe', 'unsubscribe', 'subscribe', 'unsubscribe'])
      assert.equal(socketService.health().channels, 0)
      assert.isFalse(channel.active)
    } finally {
      client.disconnect()
      await socketService.close()
      await closeHttpServer(httpServer)
    }
  }).timeout(10_000)

  test('shares an in-flight connection between concurrent connect calls', async ({ assert }) => {
    const httpServer = createServer()
    const wsServer = new WebSocketServer({ server: httpServer, path: '/socket' })
    const connections: WebSocket[] = []

    wsServer.on('connection', (socket) => {
      connections.push(socket)
    })

    const port = await listen(httpServer)

    const client = new ClientSocket({
      url: `http://127.0.0.1:${port}`,
    })

    try {
      const firstConnect = client.connect()
      const secondConnect = client.connect()

      assert.equal(firstConnect, secondConnect)

      await Promise.all([firstConnect, secondConnect])
      await waitFor(() => connections.length === 1)

      assert.equal(connections.length, 1)
      assert.isTrue(client.connected)
    } finally {
      client.disconnect()
      await closeWsServer(wsServer)
      await closeHttpServer(httpServer)
    }
  })

  test('reconnects, resubscribes, and receives events after a service restart', async ({ assert }) => {
    const subscribedChannels: string[] = []
    const received: unknown[] = []
    const firstHttpServer = createServer()

    const firstWsServer = createSocketServer(firstHttpServer, (channelName, reply) => {
      subscribedChannels.push(channelName)
      reply.ok()
    })

    const port = await listen(firstHttpServer)

    const client = new ClientSocket({
      url: `http://127.0.0.1:${port}`,
      reconnectDelay: 5,
      reconnectMaxDelay: 5,
    })

    try {
      await client.connect()
      const channel = client[resolveChannel]('chat/general')
      channel.listen('message', (message) => received.push(message))
      await channel.subscribe()

      assert.deepEqual(subscribedChannels, ['chat/general'])

      const restarted = [...firstWsServer.clients].map(
        (socket) =>
          new Promise<void>((resolve) => {
            socket.once('close', resolve)
            socket.close(SERVICE_RESTART_CODE, 'Socket service restarting')
          }),
      )

      await Promise.all(restarted)
      await closeWsServer(firstWsServer)
      await closeHttpServer(firstHttpServer)
      await waitFor(() => client.state === 'disconnected')

      const secondHttpServer = createServer()

      const secondWsServer = createSocketServer(secondHttpServer, (channelName, reply) => {
        subscribedChannels.push(channelName)
        reply.ok()
      })

      try {
        await new Promise<void>((resolve) => {
          secondHttpServer.listen(port, '127.0.0.1', resolve)
        })

        await waitFor(() => subscribedChannels.length === 2)
        broadcastChannelEvent(secondWsServer, 'chat/general', 'message', { text: 'welcome back' })
        await waitFor(() => received.length === 1)

        assert.deepEqual(subscribedChannels, ['chat/general', 'chat/general'])
        assert.deepEqual(received, [{ text: 'welcome back' }])
        assert.isTrue(channel.active)
      } finally {
        client.disconnect()
        await closeWsServer(secondWsServer)
        await closeHttpServer(secondHttpServer)
      }
    } finally {
      client.disconnect()
      await closeWsServer(firstWsServer)
      await closeHttpServer(firstHttpServer)
    }
  }).timeout(10_000)

  test('passes rejected automatic resubscriptions to the configured handler', async ({ assert, cleanup }) => {
    const runtime = globalThis as typeof globalThis & { reportError?: (error: unknown) => void }
    const previousReportError = runtime.reportError
    const reportedErrors: unknown[] = []
    runtime.reportError = (error) => reportedErrors.push(error)
    cleanup(() => {
      runtime.reportError = previousReportError
    })

    const subscriptionErrors: Array<{ channel: string; error: Error }> = []
    const firstHttpServer = createServer()
    const firstWsServer = createSocketServer(firstHttpServer, (_channelName, reply) => reply.ok())
    const port = await listen(firstHttpServer)

    const client = new ClientSocket({
      url: `http://127.0.0.1:${port}`,
      reconnectDelay: 5,
      reconnectMaxDelay: 5,
      onResubscribeError(context) {
        subscriptionErrors.push(context)
      },
    })

    try {
      await client.connect()
      await client.channel('chat/general').subscribe()

      await closeWsServer(firstWsServer)
      await closeHttpServer(firstHttpServer)
      await waitFor(() => client.state === 'disconnected')

      const secondHttpServer = createServer()

      const secondWsServer = createSocketServer(secondHttpServer, (_channelName, reply) => {
        reply.fail('Forbidden')
      })

      try {
        await new Promise<void>((resolve) => {
          secondHttpServer.listen(port, '127.0.0.1', resolve)
        })
        await waitFor(() => subscriptionErrors.length === 1 || reportedErrors.length === 1)

        assert.equal(subscriptionErrors[0].channel, 'chat/general')
        assert.equal(subscriptionErrors[0].error.message, 'Forbidden')
        assert.lengthOf(subscriptionErrors, 1)
        assert.lengthOf(reportedErrors, 0)
      } finally {
        client.disconnect()
        await closeWsServer(secondWsServer)
        await closeHttpServer(secondHttpServer)
      }
    } finally {
      client.disconnect()
      await closeWsServer(firstWsServer)
      await closeHttpServer(firstHttpServer)
    }
  }).timeout(10_000)

  test('does not reconnect when automatic reconnection is disabled', async ({ assert }) => {
    const firstHttpServer = createServer()

    const firstWsServer = createSocketServer(firstHttpServer, (_channelName, reply) => {
      reply.ok()
    })

    const port = await listen(firstHttpServer)

    const client = new ClientSocket({
      url: `http://127.0.0.1:${port}`,
      autoReconnect: false,
      reconnectDelay: 25,
    })

    try {
      await client.connect()

      await closeWsServer(firstWsServer)
      await closeHttpServer(firstHttpServer)
      await waitFor(() => client.state === 'disconnected')

      const secondHttpServer = createServer()
      const connections: WebSocket[] = []
      const secondWsServer = new WebSocketServer({ server: secondHttpServer, path: '/socket' })
      secondWsServer.on('connection', (socket) => {
        connections.push(socket)
      })

      try {
        await new Promise<void>((resolve) => {
          secondHttpServer.listen(port, '127.0.0.1', resolve)
        })
        await new Promise((resolve) => setTimeout(resolve, 100))

        assert.lengthOf(connections, 0)
      } finally {
        await closeWsServer(secondWsServer)
        await closeHttpServer(secondHttpServer)
      }
    } finally {
      client.disconnect()
      await closeWsServer(firstWsServer)
      await closeHttpServer(firstHttpServer)
    }
  }).timeout(10_000)

  test('does not reconnect after the server deliberately closes the socket', async ({ assert }) => {
    const httpServer = createServer()
    const socketService = new SocketService()
    let connections = 0
    socketService.on('connect', ({ socket }) => {
      connections += 1
      socket.disconnect()
    })
    await socketService.boot({
      httpServer,
      config: {},
      channelRouter: new ChannelRouter(),
      logger: { warn() {}, info() {} } as any,
    })
    const port = await listen(httpServer)

    const client = new ClientSocket({
      url: `http://127.0.0.1:${port}`,
      reconnectDelay: 5,
      reconnectMaxDelay: 5,
    })

    try {
      await client.connect()
      await waitFor(() => client.state === 'disconnected')
      await new Promise((resolve) => setTimeout(resolve, 40))

      assert.equal(connections, 1)
      assert.equal(client.state, 'disconnected')
    } finally {
      client.disconnect()
      await socketService.close()
      await closeHttpServer(httpServer)
    }
  })

  test('allows the close policy to reconnect after a deliberate server close', async ({ assert }) => {
    const httpServer = createServer()
    const wsServer = new WebSocketServer({ server: httpServer, path: '/socket' })
    let connections = 0
    wsServer.on('connection', (socket) => {
      connections += 1

      if (connections === 1) {
        socket.close(4000, 'maintenance')
      }
    })
    const port = await listen(httpServer)
    const closes: Array<{ code: number; reason: string }> = []

    const client = new ClientSocket({
      url: `http://127.0.0.1:${port}`,
      reconnectDelay: 5,
      reconnectMaxDelay: 5,
      shouldReconnect(event) {
        closes.push({ code: event.code, reason: event.reason })

        return true
      },
    })

    try {
      await client.connect()
      await waitFor(() => connections === 2)

      assert.deepEqual(closes, [{ code: 4000, reason: 'maintenance' }])
      assert.isTrue(client.connected)
    } finally {
      client.disconnect()
      await closeWsServer(wsServer)
      await closeHttpServer(httpServer)
    }
  })

  test('keeps protocol-looking object channel ack payloads under data', async ({ assert }) => {
    const httpServer = createServer()

    const wsServer = createSocketServer(
      httpServer,
      (_channelName, reply) => {
        reply.ok()
      },
      () => ({
        ok: true,
        data: {
          ok: false,
          error: 'domain value',
        },
      }),
    )

    const port = await listen(httpServer)

    const client = new ClientSocket({
      url: `http://127.0.0.1:${port}`,
    })

    try {
      await client.connect()
      const channel = await client[resolveChannel]('chat/general').subscribe()

      assert.deepEqual(await channel.sendWithAck('message'), {
        ok: false,
        error: 'domain value',
      })
    } finally {
      client.disconnect()
      await closeWsServer(wsServer)
      await closeHttpServer(httpServer)
    }
  })

  test('keeps presenceData channel ack payloads under data', async ({ assert }) => {
    const domainPayload = {
      presenceData: {
        channel: 'domain/value',
        users: [],
        count: 0,
      },
    }

    const httpServer = createServer()

    const wsServer = createSocketServer(
      httpServer,
      (_channelName, reply) => {
        reply.ok()
      },
      () => ({
        ok: true,
        data: domainPayload,
      }),
    )

    const port = await listen(httpServer)

    const client = new ClientSocket({
      url: `http://127.0.0.1:${port}`,
    })

    try {
      await client.connect()
      const channel = await client[resolveChannel]('chat/general').subscribe()

      assert.deepEqual(await channel.sendWithAck('message'), domainPayload)
    } finally {
      client.disconnect()
      await closeWsServer(wsServer)
      await closeHttpServer(httpServer)
    }
  })

  test('sends client whispers through the channel protocol', async ({ assert }) => {
    const whispers: Record<string, unknown>[] = []
    const httpServer = createServer()

    const wsServer = createSocketServer(
      httpServer,
      (_channelName, reply) => {
        reply.ok()
      },
      undefined,
      (message) => {
        whispers.push(message)
      },
    )

    const port = await listen(httpServer)

    const client = new ClientSocket({
      url: `http://127.0.0.1:${port}`,
    })

    try {
      await client.connect()
      const channel = await client[resolveChannel]('chat/general').subscribe()

      channel.whisper('typing', { active: true })

      await waitFor(() => whispers.length === 1)

      assert.containSubset(whispers[0], {
        type: 'whisper',
        channel: 'chat/general',
        event: 'typing',
        data: { active: true },
      })
    } finally {
      client.disconnect()
      await closeWsServer(wsServer)
      await closeHttpServer(httpServer)
    }
  })

  test('applies subscribe presence payloads from ack data', async ({ assert }) => {
    const presenceData: PresenceData = {
      channel: 'presence/general',
      users: [
        {
          id: 'user-1',
          name: 'Ada',
          joinedAt: '2026-06-03T00:00:00.000Z',
        },
      ],
      count: 1,
    }

    const httpServer = createServer()

    const wsServer = createSocketServer(httpServer, (_channelName, reply) => {
      reply.ok({ presenceData })
    })

    const port = await listen(httpServer)

    const client = new ClientSocket({
      url: `http://127.0.0.1:${port}`,
    })

    const hereUsers: unknown[] = []

    try {
      await client.connect()

      const channel = await client[resolveChannel]('presence/general')
        .here((users) => {
          hereUsers.push(users)
        })
        .subscribe()

      assert.deepEqual(hereUsers, [presenceData.users])
      assert.deepEqual(channel.users, presenceData.users)
      assert.equal(channel.count, 1)
    } finally {
      client.disconnect()
      await closeWsServer(wsServer)
      await closeHttpServer(httpServer)
    }
  })

  test('ignores malformed presence updates without replacing channel state', async ({ assert }) => {
    const presenceData: PresenceData = {
      channel: 'presence/general',
      users: [
        {
          id: 'user-1',
          name: 'Ada',
          joinedAt: '2026-06-03T00:00:00.000Z',
        },
      ],
      count: 1,
    }

    const httpServer = createServer()

    const wsServer = createSocketServer(httpServer, (_channelName, reply) => {
      reply.ok({ presenceData })
    })

    const port = await listen(httpServer)
    const snapshots: string[][] = []
    const client = new ClientSocket({ url: `http://127.0.0.1:${port}` })

    const channel = client[resolveChannel]('presence/general').here((users) =>
      snapshots.push(users.map((user) => user.name as string)),
    )

    try {
      await client.connect()
      await channel.subscribe()

      broadcastChannelEvent(wsServer, 'presence/general', 'presence:update', {
        channel: 'presence/general',
        users: null,
        count: 0,
      })
      broadcastChannelEvent(wsServer, 'presence/general', 'presence:update', {
        channel: 'presence/general',
        users: [{ name: 'Broken', joinedAt: '2026-06-03T00:00:00.000Z' }],
        count: 1,
      })
      await new Promise((resolve) => setTimeout(resolve, 25))

      assert.deepEqual(snapshots, [['Ada']])
      assert.deepEqual(channel.users, presenceData.users)
      assert.equal(channel.count, 1)
    } finally {
      client.disconnect()
      await closeWsServer(wsServer)
      await closeHttpServer(httpServer)
    }
  })

  test('keeps channel callbacks and subscription intent when a reconnect subscribe fails before a later reconnect succeeds', async ({
    assert,
  }) => {
    const initialPresence: PresenceData = {
      channel: 'presence/general',
      users: [{ id: '1', name: 'Ada', joinedAt: '2026-06-03T08:00:00.000Z' }],
      count: 1,
    }

    const joinedPresence: PresenceData = {
      channel: 'presence/general',
      users: [
        { id: '1', name: 'Ada', joinedAt: '2026-06-03T08:00:00.000Z' },
        { id: '2', name: 'Bert', joinedAt: '2026-06-03T08:01:00.000Z' },
      ],
      count: 2,
    }

    const leftPresence: PresenceData = {
      channel: 'presence/general',
      users: [{ id: '2', name: 'Bert', joinedAt: '2026-06-03T08:01:00.000Z' }],
      count: 1,
    }

    const subscribedChannels: string[] = []
    const messages: string[] = []
    const hereSnapshots: string[][] = []
    const joiningUsers: string[] = []
    const leavingUsers: string[] = []

    const firstHttpServer = createServer()

    const firstWsServer = createSocketServer(firstHttpServer, (channelName, reply) => {
      subscribedChannels.push(`first:${channelName}`)
      reply.ok({ presenceData: initialPresence })
    })

    const port = await listen(firstHttpServer)

    const client = new ClientSocket({
      url: `http://127.0.0.1:${port}`,
    })

    const channel = client[resolveChannel]('presence/general')
      .listen<{ text: string }>('chat:message', (message) => messages.push(message.text))
      .here((users) => hereSnapshots.push(users.map((user) => user.name as string)))
      .joining((user) => joiningUsers.push(user.name as string))
      .leaving((user) => leavingUsers.push(user.name as string))

    try {
      await client.connect()
      await channel.subscribe()

      assert.isTrue(channel.subscribed)
      assert.deepEqual(subscribedChannels, ['first:presence/general'])
      assert.deepEqual(hereSnapshots, [['Ada']])

      await closeWsServer(firstWsServer)
      await closeHttpServer(firstHttpServer)
      await waitFor(() => client.state === 'disconnected')

      let resolveFailedSubscribe!: () => void

      const failedSubscribe = new Promise<void>((resolve) => {
        resolveFailedSubscribe = resolve
      })

      const secondHttpServer = createServer()

      const secondWsServer = createSocketServer(secondHttpServer, (channelName, reply) => {
        subscribedChannels.push(`second:${channelName}`)
        reply.fail('temporary subscribe failure')
        resolveFailedSubscribe()
        setTimeout(() => reply.close(), 10)
      })

      try {
        await new Promise<void>((resolve) => {
          secondHttpServer.listen(port, '127.0.0.1', resolve)
        })
        await failedSubscribe
        await waitFor(() => client.state === 'disconnected')

        assert.isTrue(channel.subscribed)

        await closeWsServer(secondWsServer)
        await closeHttpServer(secondHttpServer)

        let resolveSuccessfulResubscribe!: () => void

        const successfulResubscribe = new Promise<void>((resolve) => {
          resolveSuccessfulResubscribe = resolve
        })

        const thirdHttpServer = createServer()

        const thirdWsServer = createSocketServer(thirdHttpServer, (channelName, reply) => {
          subscribedChannels.push(`third:${channelName}`)
          reply.ok({ presenceData: initialPresence })
          resolveSuccessfulResubscribe()
        })

        try {
          await new Promise<void>((resolve) => {
            thirdHttpServer.listen(port, '127.0.0.1', resolve)
          })
          await successfulResubscribe
          await waitFor(() => channel.active)

          broadcastChannelEvent(thirdWsServer, 'presence/general', 'chat:message', {
            text: 'callback survived',
          })
          broadcastChannelEvent(thirdWsServer, 'presence/general', 'presence:update', joinedPresence)
          broadcastChannelEvent(thirdWsServer, 'presence/general', 'presence:update', leftPresence)

          await waitFor(() => messages.length === 1 && joiningUsers.includes('Bert') && leavingUsers.includes('Ada'))

          assert.deepEqual(subscribedChannels, [
            'first:presence/general',
            'second:presence/general',
            'third:presence/general',
          ])
          assert.deepEqual(messages, ['callback survived'])
          assert.deepEqual(joiningUsers, ['Bert'])
          assert.deepEqual(leavingUsers, ['Ada'])
          assert.deepEqual(hereSnapshots, [['Ada'], ['Ada'], ['Ada', 'Bert'], ['Bert']])
          assert.isTrue(channel.subscribed)
        } finally {
          client.disconnect()
          await closeWsServer(thirdWsServer)
          await closeHttpServer(thirdHttpServer)
        }
      } finally {
        await closeWsServer(secondWsServer)
        await closeHttpServer(secondHttpServer)
      }
    } finally {
      client.disconnect()
      await closeWsServer(firstWsServer)
      await closeHttpServer(firstHttpServer)
    }
  }).timeout(15_000)

  test('delivers events to channel handlers registered after a disconnect', async ({ assert }) => {
    const messages: string[] = []
    const httpServer = createServer()
    const wsServer = createSocketServer(httpServer, (_channelName, reply) => reply.ok())
    const port = await listen(httpServer)
    const client = new ClientSocket({ url: `http://127.0.0.1:${port}` })

    try {
      await client.connect()
      await client.channel('chat/general').subscribe()
      client.disconnect()

      const channel = client
        .channel('chat/general')
        .listen<{ text: string }>('chat:message', (message) => messages.push(message.text))

      await client.connect()
      await channel.subscribe()

      broadcastChannelEvent(wsServer, 'chat/general', 'chat:message', { text: 'hello' })
      await waitFor(() => messages.length > 0, 1000)

      assert.deepEqual(messages, ['hello'])
    } finally {
      client.disconnect()
      await closeWsServer(wsServer)
      await closeHttpServer(httpServer)
    }
  }).timeout(10_000)

  test('keeps the fresh channel subscribed when a stale reference unsubscribes after disconnect', async ({
    assert,
  }) => {
    class NewsChannel extends BaseChannel {
      static pattern = 'news'
    }

    const httpServer = createServer()
    const socketService = new SocketService()
    const router = new ChannelRouter()
    router.register(NewsChannel)
    await socketService.boot({ httpServer, config: {}, channelRouter: router, logger: { warn() {}, info() {} } as any })
    const port = await listen(httpServer)
    const client = new ClientSocket({ url: `http://127.0.0.1:${port}`, autoReconnect: false })
    const items: unknown[] = []

    try {
      const stale = client.channel('news')
      await client.connect()
      await stale.subscribe()
      client.disconnect()

      await client.connect()
      const fresh = client.channel('news').listen('news:item', (item) => items.push(item))
      await fresh.subscribe()

      await stale.unsubscribe()
      socketService.to('news').emit('news:item', { id: 1 })
      await waitFor(() => items.length > 0, 1000)

      assert.deepEqual(items, [{ id: 1 }])
      assert.equal(socketService.health().channels, 1)
      await assert.rejects(() => stale.subscribe(), /socket\.channel\(\)/)
    } finally {
      client.disconnect()
      await socketService.close()
      await closeHttpServer(httpServer)
    }
  }).timeout(10_000)

  test('stops channel callbacks after explicit unsubscribe', async ({ assert }) => {
    const initialPresence: PresenceData = {
      channel: 'presence/general',
      users: [{ id: '1', name: 'Ada', joinedAt: '2026-06-03T08:00:00.000Z' }],
      count: 1,
    }

    const joinedPresence: PresenceData = {
      channel: 'presence/general',
      users: [
        { id: '1', name: 'Ada', joinedAt: '2026-06-03T08:00:00.000Z' },
        { id: '2', name: 'Bert', joinedAt: '2026-06-03T08:01:00.000Z' },
      ],
      count: 2,
    }

    const messages: string[] = []
    const hereSnapshots: string[][] = []
    const joiningUsers: string[] = []

    const httpServer = createServer()

    const wsServer = createSocketServer(httpServer, (_channelName, reply) => {
      reply.ok({ presenceData: initialPresence })
    })

    const port = await listen(httpServer)

    const client = new ClientSocket({
      url: `http://127.0.0.1:${port}`,
    })

    const channel = client[resolveChannel]('presence/general')
      .listen<{ text: string }>('chat:message', (message) => messages.push(message.text))
      .here((users) => hereSnapshots.push(users.map((user) => user.name as string)))
      .joining((user) => joiningUsers.push(user.name as string))

    try {
      await client.connect()
      await channel.subscribe()
      await channel.unsubscribe()

      assert.isFalse(channel.subscribed)
      assert.isFalse(channel.active)

      broadcastChannelEvent(wsServer, 'presence/general', 'chat:message', {
        text: 'should not fire',
      })
      broadcastChannelEvent(wsServer, 'presence/general', 'presence:update', joinedPresence)
      await new Promise((resolve) => setTimeout(resolve, 50))

      assert.deepEqual(messages, [])
      assert.deepEqual(joiningUsers, [])
      assert.deepEqual(hereSnapshots, [['Ada']])
    } finally {
      client.disconnect()
      await closeWsServer(wsServer)
      await closeHttpServer(httpServer)
    }
  }).timeout(10_000)
})
