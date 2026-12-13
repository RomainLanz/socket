import { test } from '@japa/runner'
import { StrictMode, createElement, useEffect, useLayoutEffect } from 'react'
import { act, create, type ReactTestRenderer } from 'react-test-renderer'
import { computed, createRenderer, defineComponent, h, onMounted, onUnmounted, watch } from 'vue'
import { BaseChannel } from '../src/base_channel.js'
import { acquireChannel, acquireSocketOwnership, type FrameworkChannel } from '../src/client/framework.js'
import { createSocketHooks } from '../src/client/react.js'
import { Socket } from '../src/client/socket.js'
import { createSocketComposables } from '../src/client/vue.js'
import { onMessage } from '../src/decorators.js'
import { present } from './helpers/present.js'
import { replaceGlobal } from './helpers/replace_global.js'

class ChatChannel extends BaseChannel<unknown, { message: { id: string; body: string }; typing: { user: string } }> {
  @onMessage('send')
  send(_socket: unknown, _payload: { body: string }) {
    return { accepted: true } as const
  }
}

class PersonPresenceChannel extends BaseChannel<unknown, { presence: { online: boolean } }> {
  @onMessage('ping')
  ping(_socket: unknown, _payload: { at: number }) {
    return { accepted: true } as const
  }
}

class LobbyChannel extends BaseChannel<unknown, { joined: { user: string }; left: { reason: string } }> {}

interface AppSocket {
  readonly channels: {
    readonly 'lobby': {
      readonly params: undefined
      readonly channel: typeof LobbyChannel
      readonly handlers: {}
    }
    readonly 'chat/:room': {
      readonly params: { readonly room: string | number }
      readonly channel: typeof ChatChannel
      readonly handlers: { readonly send: 'send' }
    }
    readonly 'admin/people/:personType/:personId': {
      readonly params: {
        readonly personType: string | number
        readonly personId: string | number
      }
      readonly channel: typeof PersonPresenceChannel
      readonly handlers: { readonly ping: 'ping' }
    }
  }
}

const react = createSocketHooks<AppSocket>()
const vue = createSocketComposables<AppSocket>()

function assertFrameworkTypes() {
  const reactChannel = react.useChannel('chat/:room', { room: 'general' })
  reactChannel?.send('send', { body: 'hello' })
  react.useChannelEvent('chat/:room', { room: 'general' }, 'message', (message) => message.id)
  // @ts-expect-error generated channel patterns stay strict
  react.useChannel('missing')
  react.useChannelEvent(
    'chat/:room',
    { room: 'general' },
    'message',
    // @ts-expect-error server event payload is inferred from AppSocket
    (message: { missing: true }) => message,
  )

  const vueChannel = vue.useChannel('chat/:room', () => ({ room: 'general' }))
  vueChannel.value?.send('send', { body: 'hello' })
  vue.useChannelEvent('chat/:room', { room: 'general' }, 'message', (message) => message.body)
  // @ts-expect-error generated channel patterns stay strict
  vue.useChannel('missing')

  const personParameters = computed(() => ({ personType: 'official', personId: '123' }))
  const personChannel = vue.useChannel('admin/people/:personType/:personId', personParameters)
  personChannel.value?.send('ping', { at: Date.now() })
  vue.useChannelEvent('admin/people/:personType/:personId', personParameters, 'presence', (presence) => presence.online)
  const reactPersonChannel = react.useChannel('admin/people/:personType/:personId', personParameters.value)
  reactPersonChannel?.send('ping', { at: Date.now() })
  react.useChannelEvent(
    'admin/people/:personType/:personId',
    personParameters.value,
    'presence',
    (presence) => presence.online,
  )
  vue.useChannelEvent(
    'admin/people/:personType/:personId',
    personParameters,
    'presence',
    // @ts-expect-error server event payload remains inferred for reactive parameters
    (presence: { missing: true }) => presence,
  )
  // @ts-expect-error all required parameters must be provided
  vue.useChannel('admin/people/:personType/:personId', { personType: 'official' })
  // @ts-expect-error the socket owns its connection state
  vue.useSocketState().state.value = 'connected'
  // @ts-expect-error all required parameters must be provided
  react.useChannel('admin/people/:personType/:personId', { personType: 'official' })

  // Each handler receives the payload of its own event, not the union of the channel events
  react.useChannelEvent('chat/:room', { room: 'general' }, 'typing', (typing) => typing.user)
  vue.useChannelEvent('chat/:room', { room: 'general' }, 'typing', (typing) => typing.user)
  react.useChannelEvent('lobby', 'joined', (joined) => joined.user)
  vue.useChannelEvent('lobby', 'left', (left) => left.reason)
  // @ts-expect-error the payload of 'message' has no user
  react.useChannelEvent('chat/:room', { room: 'general' }, 'message', (message) => message.user)
  // @ts-expect-error the payload of 'message' has no user
  vue.useChannelEvent('chat/:room', { room: 'general' }, 'message', (message) => message.user)
  // @ts-expect-error the payload of 'joined' has no reason
  react.useChannelEvent('lobby', 'joined', (joined) => joined.reason)
  // @ts-expect-error the payload of 'left' has no user
  vue.useChannelEvent('lobby', 'left', (left) => left.user)
}

function assertFrameworkPatternUnions(pattern: 'chat/:room' | 'admin/people/:personType/:personId') {
  // @ts-expect-error React parameters must stay correlated with the selected dynamic pattern
  react.useChannel(pattern, { room: 'general' })
  // @ts-expect-error Vue parameters must stay correlated with the selected dynamic pattern
  vue.useChannel(pattern, { room: 'general' })
}

void [assertFrameworkTypes, assertFrameworkPatternUnions]

async function flushTransitions(): Promise<void> {
  await new Promise((resolve) => setTimeout(resolve, 0))
  await Promise.resolve()
}

class BrowserWebSocket {
  static readonly OPEN = 1
  readyState = 0
  readonly requests: string[] = []
  autoReplySubscribe = true
  autoReplyUnsubscribe = true
  #pendingAcks: string[] = []
  #listeners = new Map<string, Set<(event: { data?: string }) => void>>()

  addEventListener(event: string, listener: (event: { data?: string }) => void): void {
    const listeners = this.#listeners.get(event) ?? new Set()
    listeners.add(listener)
    this.#listeners.set(event, listeners)
  }

  removeEventListener(event: string, listener: (event: { data?: string }) => void): void {
    this.#listeners.get(event)?.delete(listener)
  }

  open(): void {
    this.readyState = BrowserWebSocket.OPEN
    this.#emit('open', {})
  }

  close(): void {
    this.readyState = 3
  }

  send(raw: string): void {
    const message = JSON.parse(raw) as { id: string; type: string }
    this.requests.push(message.type)

    if (message.type !== 'subscribe' && message.type !== 'unsubscribe') {
      return
    }

    const autoReply = message.type === 'subscribe' ? this.autoReplySubscribe : this.autoReplyUnsubscribe

    if (autoReply) {
      queueMicrotask(() => this.#ack(message.id))
    } else {
      this.#pendingAcks.push(message.id)
    }
  }

  /** Acknowledges the oldest subscribe or unsubscribe request still waiting for a reply. */
  replyToPending(): void {
    const id = this.#pendingAcks.shift()

    if (id) {
      this.#ack(id)
    }
  }

  #ack(id: string): void {
    this.#emit('message', { data: JSON.stringify({ id, type: 'ack', ok: true }) })
  }

  serverEvent(channel: string, event: string, data: unknown): void {
    this.#emit('message', {
      data: JSON.stringify({ type: 'event', channel, event, data }),
    })
  }

  #emit(event: string, payload: { data?: string }): void {
    for (const listener of this.#listeners.get(event) ?? []) {
      listener(payload)
    }
  }
}

/** Replaces the global WebSocket with BrowserWebSocket doubles. */
function installBrowserWebSocket() {
  const browserSockets: BrowserWebSocket[] = []

  const restore = replaceGlobal(
    'WebSocket',
    class extends BrowserWebSocket {
      constructor() {
        super()
        browserSockets.push(this)
      }
    },
  )

  return { browserSockets, restore }
}

/** Connects a client socket through a new BrowserWebSocket double. */
async function connectSocket(browserSockets: BrowserWebSocket[]) {
  const socket = new Socket<AppSocket>({ url: 'ws://example.test', autoReconnect: false })
  const connection = socket.connect()
  present(browserSockets.at(-1)).open()
  await connection

  return socket
}

function presenceUpdate(channel: string) {
  return {
    channel,
    users: [{ id: 'user-1', joinedAt: '2026-01-01T00:00:00.000Z' }],
    count: 1,
  }
}

/**
 * Mounts a component that provides `socket` to a child running `setup`,
 * with a renderer that creates no DOM.
 */
function mountVue(socket: Socket<AppSocket>, setup: () => void) {
  const renderer = createRenderer<object, object>({
    insert() {},
    remove() {},
    createElement: () => ({}),
    createText: () => ({}),
    createComment: () => ({}),
    setText() {},
    setElementText() {},
    parentNode: () => null,
    nextSibling: () => null,
    patchProp() {},
  })

  const Child = defineComponent({
    setup() {
      setup()

      return () => null
    },
  })

  const app = renderer.createApp(
    defineComponent({
      setup() {
        vue.provideSocket(socket)

        return () => h(Child)
      },
    }),
  )

  app.mount({})

  return { unmount: () => app.unmount() }
}

test.group('framework channel lifecycle', () => {
  test('shares subscriptions and listeners until the final lease is released', async ({ assert, cleanup }) => {
    const { browserSockets, restore } = installBrowserWebSocket()
    cleanup(restore)
    const socket = await connectSocket(browserSockets)
    const browser = browserSockets[0]
    const first = acquireChannel(socket, 'chat/:room', { room: 'general' })
    const second = acquireChannel(socket, 'chat/:room', { room: 'general' })
    const messages: string[] = []

    first.lease.listen('message', (message: { body: string }) => messages.push(`first:${message.body}`))
    second.lease.listen('message', (message: { body: string }) => messages.push(`second:${message.body}`))
    await flushTransitions()

    assert.deepEqual(browser.requests, ['subscribe'])
    browser.serverEvent('chat/general', 'message', { body: 'one' })
    assert.deepEqual(messages, ['first:one', 'second:one'])

    first.lease.release()
    await flushTransitions()
    assert.deepEqual(browser.requests, ['subscribe'])
    browser.serverEvent('chat/general', 'message', { body: 'two' })
    assert.deepEqual(messages, ['first:one', 'second:one', 'second:two'])

    second.lease.release()
    await flushTransitions()
    assert.deepEqual(browser.requests, ['subscribe', 'unsubscribe'])
    socket.disconnect()
  })

  test('coalesces teardown and reacquisition in the same turn', async ({ assert, cleanup }) => {
    const { browserSockets, restore } = installBrowserWebSocket()
    cleanup(restore)
    const socket = await connectSocket(browserSockets)
    const first = acquireChannel(socket, 'chat/:room', { room: 'general' })
    await flushTransitions()

    first.lease.release()
    const second = acquireChannel(socket, 'chat/:room', { room: 'general' })
    await flushTransitions()

    assert.deepEqual(browserSockets[0].requests, ['subscribe'])

    second.lease.release()
    await flushTransitions()
    socket.disconnect()
  })

  test('waits for a borrowed socket to connect before subscribing', async ({ assert, cleanup }) => {
    const { browserSockets, restore } = installBrowserWebSocket()
    cleanup(restore)
    const socket = new Socket<AppSocket>({ url: 'ws://example.test', autoReconnect: false })
    const acquired = acquireChannel(socket, 'chat/:room', { room: 'general' })
    await flushTransitions()
    assert.lengthOf(browserSockets, 0)

    const connection = socket.connect()
    browserSockets[0].open()
    await connection
    await flushTransitions()
    assert.deepEqual(browserSockets[0].requests, ['subscribe'])

    acquired.lease.release()
    await flushTransitions()
    socket.disconnect()
  })

  test('connects owned sockets without disconnecting strict-mode remounts', async ({ assert, cleanup }) => {
    const { browserSockets, restore } = installBrowserWebSocket()
    cleanup(restore)
    const socket = new Socket<AppSocket>({ url: 'ws://example.test', autoReconnect: false })
    const firstRelease = acquireSocketOwnership(socket)
    await Promise.resolve()
    assert.lengthOf(browserSockets, 1)
    browserSockets[0].open()

    firstRelease()
    const secondRelease = acquireSocketOwnership(socket)
    await Promise.resolve()
    assert.equal(socket.state, 'connected')
    assert.lengthOf(browserSockets, 1)

    secondRelease()
    await Promise.resolve()
    assert.equal(socket.state, 'disconnected')
  })

  test('serializes reacquisition while the final unsubscribe is pending', async ({ assert, cleanup }) => {
    const { browserSockets, restore } = installBrowserWebSocket()
    cleanup(restore)
    const socket = await connectSocket(browserSockets)
    const browser = browserSockets[0]
    const first = acquireChannel(socket, 'chat/:room', { room: 'general' })
    await flushTransitions()

    browser.autoReplyUnsubscribe = false
    first.lease.release()
    await flushTransitions()
    assert.deepEqual(browser.requests, ['subscribe', 'unsubscribe'])

    const second = acquireChannel(socket, 'chat/:room', { room: 'general' })
    browser.replyToPending()
    await flushTransitions()
    assert.deepEqual(browser.requests, ['subscribe', 'unsubscribe', 'subscribe'])

    const third = acquireChannel(socket, 'chat/:room', { room: 'general' })
    second.lease.release()
    await flushTransitions()
    assert.deepEqual(browser.requests, ['subscribe', 'unsubscribe', 'subscribe'])

    browser.autoReplyUnsubscribe = true
    third.lease.release()
    await flushTransitions()
    assert.deepEqual(browser.requests, ['subscribe', 'unsubscribe', 'subscribe', 'unsubscribe'])
    socket.disconnect()
  })

  test('keeps equal listener functions independently leased', async ({ assert, cleanup }) => {
    const { browserSockets, restore } = installBrowserWebSocket()
    cleanup(restore)
    const socket = await connectSocket(browserSockets)
    const first = acquireChannel(socket, 'chat/:room', { room: 'general' })
    const second = acquireChannel(socket, 'chat/:room', { room: 'general' })
    let calls = 0
    const handler = () => calls++
    first.lease.listen('message', handler)
    second.lease.listen('message', handler)
    await flushTransitions()

    browserSockets[0].serverEvent('chat/general', 'message', {})
    assert.equal(calls, 2)
    first.lease.release()
    browserSockets[0].serverEvent('chat/general', 'message', {})
    assert.equal(calls, 3)

    second.lease.release()
    await flushTransitions()
    socket.disconnect()
  })

  test('preserves a direct subscription acquired before a framework lease', async ({ assert, cleanup }) => {
    const { browserSockets, restore } = installBrowserWebSocket()
    cleanup(restore)
    const socket = await connectSocket(browserSockets)
    const channel = socket.channel('chat/:room', { room: 'general' })
    const received: string[] = []
    channel.listen('message', (message) => received.push(`direct:${message.body}`))
    await channel.subscribe()

    const framework = acquireChannel(socket, 'chat/:room', { room: 'general' })
    framework.lease.listen('message', (message: { body: string }) => received.push(`framework:${message.body}`))
    await flushTransitions()
    framework.lease.release()
    await flushTransitions()

    assert.isTrue(channel.subscribed)
    assert.isTrue(channel.active)
    assert.notInclude(browserSockets[0].requests, 'unsubscribe')
    browserSockets[0].serverEvent('chat/general', 'message', { id: '1', body: 'still-live' })
    assert.deepEqual(received, ['direct:still-live'])
    await channel.unsubscribe()
    socket.disconnect()
  })

  test('preserves a direct subscription acquired after a framework lease', async ({ assert, cleanup }) => {
    const { browserSockets, restore } = installBrowserWebSocket()
    cleanup(restore)
    const socket = await connectSocket(browserSockets)
    const framework = acquireChannel(socket, 'chat/:room', { room: 'general' })
    await flushTransitions()

    const channel = socket.channel('chat/:room', { room: 'general' })
    let directCalls = 0
    channel.listen('message', () => directCalls++)
    await channel.subscribe()
    framework.lease.release()
    await flushTransitions()

    assert.isTrue(channel.subscribed)
    assert.notInclude(browserSockets[0].requests, 'unsubscribe')
    browserSockets[0].serverEvent('chat/general', 'message', null)
    assert.equal(directCalls, 1)
    await channel.unsubscribe()
    socket.disconnect()
  })

  test('cancels a pending subscribe promptly and permits reacquisition', async ({ assert, cleanup }) => {
    const { browserSockets, restore } = installBrowserWebSocket()
    cleanup(restore)
    const socket = await connectSocket(browserSockets)
    const browser = browserSockets[0]
    const channel = socket.channel('chat/:room', { room: 'general' })
    browser.autoReplySubscribe = false
    const first = acquireChannel(socket, 'chat/:room', { room: 'general' })
    assert.deepEqual(browser.requests, ['subscribe'])

    first.lease.release()
    await Promise.resolve()
    await Promise.resolve()
    assert.deepEqual(browser.requests, ['subscribe', 'unsubscribe'])
    assert.isFalse(channel.subscribed)

    browser.autoReplySubscribe = true
    const second = acquireChannel(socket, 'chat/:room', { room: 'general' })
    await flushTransitions()
    assert.deepEqual(browser.requests, ['subscribe', 'unsubscribe', 'subscribe'])
    assert.strictEqual(second.channel, channel)
    assert.isTrue(channel.active)

    // The ack of the cancelled subscribe arrives late.
    browser.replyToPending()
    second.lease.release()
    await flushTransitions()
    assert.deepEqual(browser.requests, ['subscribe', 'unsubscribe', 'subscribe', 'unsubscribe'])
    socket.disconnect()
  })

  test('preserves a direct listener acquired during a pending unsubscribe', async ({ assert, cleanup }) => {
    const { browserSockets, restore } = installBrowserWebSocket()
    cleanup(restore)
    const socket = await connectSocket(browserSockets)
    const browser = browserSockets[0]
    const framework = acquireChannel(socket, 'chat/:room', { room: 'general' })
    await flushTransitions()

    browser.autoReplyUnsubscribe = false
    framework.lease.release()
    await Promise.resolve()
    assert.deepEqual(browser.requests, ['subscribe', 'unsubscribe'])

    const channel = socket.channel('chat/:room', { room: 'general' })
    let received = 0
    channel.listen('message', () => received++)
    const directSubscribe = channel.subscribe()
    browser.replyToPending()
    await directSubscribe
    browser.serverEvent('chat/general', 'message', null)
    assert.equal(received, 1)

    browser.autoReplyUnsubscribe = true
    await channel.unsubscribe()
    socket.disconnect()
  })

  test('keeps managed channel identity through disconnect, reconnect, and final release', async ({
    assert,
    cleanup,
  }) => {
    const { browserSockets, restore } = installBrowserWebSocket()
    cleanup(restore)

    const socket = new Socket<AppSocket>({ url: 'ws://example.test', autoReconnect: false })
    const acquired = acquireChannel(socket, 'chat/:room', { room: 'general' })
    const channel = socket.channel('chat/:room', { room: 'general' })
    assert.strictEqual(acquired.channel, channel)

    const firstConnection = socket.connect()
    browserSockets[0].open()
    await firstConnection
    await flushTransitions()
    assert.isTrue(channel.active)

    socket.disconnect()
    assert.strictEqual(socket.channel('chat/:room', { room: 'general' }), channel)
    assert.isFalse(channel.active)

    const secondConnection = socket.connect()
    browserSockets[1].open()
    await secondConnection
    await flushTransitions()
    assert.strictEqual(socket.channel('chat/:room', { room: 'general' }), acquired.channel)
    assert.isTrue(channel.active)

    acquired.lease.release()
    await flushTransitions()
    assert.deepEqual(
      browserSockets.flatMap((browser) => browser.requests),
      ['subscribe', 'subscribe', 'unsubscribe'],
    )
    assert.isFalse(channel.subscribed)
    socket.disconnect()
  })

  test('keeps a reacquired framework listener across disconnect during unsubscribe', async ({ assert, cleanup }) => {
    const { browserSockets, restore } = installBrowserWebSocket()
    cleanup(restore)

    const socket = new Socket<AppSocket>({ url: 'ws://example.test', autoReconnect: false })
    const first = acquireChannel(socket, 'chat/:room', { room: 'general' })
    const firstConnection = socket.connect()
    browserSockets[0].open()
    await firstConnection
    await flushTransitions()

    browserSockets[0].autoReplyUnsubscribe = false
    first.lease.release()
    await Promise.resolve()
    const second = acquireChannel(socket, 'chat/:room', { room: 'general' })
    let received = 0
    second.lease.listen('message', () => received++)
    socket.disconnect()
    await flushTransitions()

    const secondConnection = socket.connect()
    browserSockets[1].open()
    await secondConnection
    await flushTransitions()
    browserSockets[1].serverEvent('chat/general', 'message', null)
    assert.equal(received, 1)

    second.lease.release()
    await flushTransitions()
    socket.disconnect()
  })

  test('clears direct intent on disconnect while a lease keeps the channel and its callbacks', async ({
    assert,
    cleanup,
  }) => {
    const { browserSockets, restore } = installBrowserWebSocket()
    cleanup(restore)

    const socket = new Socket<AppSocket>({ url: 'ws://example.test', autoReconnect: false })
    const framework = acquireChannel(socket, 'chat/:room', { room: 'general' })
    const channel = socket.channel('chat/:room', { room: 'general' })
    const firstConnection = socket.connect()
    browserSockets[0].open()
    await firstConnection
    await flushTransitions()
    let directCalls = 0
    let frameworkCalls = 0
    channel.listen('message', () => directCalls++)
    framework.lease.listen('message', () => frameworkCalls++)
    await channel.subscribe()

    socket.disconnect()
    assert.strictEqual(socket.channel('chat/:room', { room: 'general' }), channel)

    const secondConnection = socket.connect()
    browserSockets[1].open()
    await secondConnection
    await flushTransitions()
    browserSockets[1].serverEvent('chat/general', 'message', null)
    assert.equal(directCalls, 1)
    assert.equal(frameworkCalls, 1)
    assert.deepEqual(browserSockets[1].requests, ['subscribe'])

    framework.lease.release()
    await flushTransitions()
    assert.isFalse(channel.subscribed)
    socket.disconnect()
  })

  test('keeps a directly reacquired channel cached while leave is pending', async ({ assert, cleanup }) => {
    const { browserSockets, restore } = installBrowserWebSocket()
    cleanup(restore)

    const socket = new Socket<AppSocket>({ url: 'ws://example.test', autoReconnect: false })
    const connection = socket.connect()
    browserSockets[0].open()
    await connection
    const channel = socket.channel('chat/:room', { room: 'general' })
    await channel.subscribe()

    browserSockets[0].autoReplyUnsubscribe = false
    const leaving = socket.leave('chat/general')
    await Promise.resolve()
    let received = 0
    channel.listen('message', () => received++)
    const resubscribing = channel.subscribe()
    browserSockets[0].replyToPending()
    await Promise.all([leaving, resubscribing])

    assert.strictEqual(socket.channel('chat/:room', { room: 'general' }), channel)
    assert.isTrue(channel.subscribed)
    assert.isTrue(channel.active)
    browserSockets[0].serverEvent('chat/general', 'message', null)
    assert.equal(received, 1)
    assert.deepEqual(browserSockets[0].requests, ['subscribe', 'unsubscribe', 'subscribe'])

    browserSockets[0].autoReplyUnsubscribe = true
    await channel.unsubscribe()
    socket.disconnect()
  })

  test('React publishes only the channel acquired after a pending leave settles', async ({ assert, cleanup }) => {
    const { browserSockets, restore } = installBrowserWebSocket()
    cleanup(restore)
    cleanup(replaceGlobal('IS_REACT_ACT_ENVIRONMENT', true))

    const socket = new Socket<AppSocket>({ url: 'ws://example.test', autoReconnect: false })
    const connection = socket.connect()
    browserSockets[0].open()
    await connection
    const staleChannel = socket.channel('chat/:room', { room: 'general' })
    await staleChannel.subscribe()
    browserSockets[0].autoReplyUnsubscribe = false
    const leaving = socket.leave('chat/general')
    await Promise.resolve()

    const renderedChannels: Array<FrameworkChannel<AppSocket, 'chat/:room'> | null> = []

    function Probe() {
      renderedChannels.push(react.useChannel('chat/:room', { room: 'general' }))

      return null
    }

    function SettleLeave() {
      useLayoutEffect(() => browserSockets[0].replyToPending(), [])

      return null
    }

    // @ts-expect-error Scheduler's testing entrypoint does not publish declarations.
    const Scheduler = (await import('scheduler/unstable_mock.js')) as {
      unstable_flushUntilNextPaint(): void
      unstable_flushAllWithoutAsserting(): void
    }

    // Render outside act() so the leave settles between two paints, then go back to act().
    const restoreActEnvironment = replaceGlobal('IS_REACT_ACT_ENVIRONMENT', false)

    const renderer: ReactTestRenderer = create(
      createElement(
        StrictMode,
        null,
        createElement(react.SocketProvider, { socket }, createElement(Probe), createElement(SettleLeave)),
      ),
    )

    Scheduler.unstable_flushUntilNextPaint()
    await leaving
    assert.notStrictEqual(socket.channel('chat/:room', { room: 'general' }), staleChannel)

    restoreActEnvironment()
    await act(async () => Scheduler.unstable_flushAllWithoutAsserting())
    await flushTransitions()

    const published = present(renderedChannels.at(-1))
    assert.isNull(renderedChannels[0])
    assert.notStrictEqual(published, staleChannel)
    assert.strictEqual(published, socket.channel('chat/:room', { room: 'general' }))
    assert.isTrue(published.subscribed)

    browserSockets[0].autoReplyUnsubscribe = true
    await act(async () => renderer.unmount())
    await flushTransitions()
    assert.isFalse(published.subscribed)
    socket.disconnect()
  })

  test('React keeps whisper and here() callbacks of a leased channel across disconnect', async ({
    assert,
    cleanup,
  }) => {
    const { browserSockets, restore } = installBrowserWebSocket()
    cleanup(restore)
    cleanup(replaceGlobal('IS_REACT_ACT_ENVIRONMENT', true))

    const socket = new Socket<AppSocket>({ url: 'ws://example.test', autoReconnect: false })
    const connection = socket.connect()
    browserSockets[0].open()
    await connection
    const received = { whispers: 0, here: 0 }

    function Room() {
      const channel = react.useChannel('chat/:room', { room: 'general' })
      useEffect(() => {
        channel?.listenForWhisper('typing', () => received.whispers++)
        channel?.here(() => received.here++)
      }, [channel])

      return null
    }

    let renderer!: ReactTestRenderer
    await act(async () => {
      renderer = create(createElement(react.SocketProvider, { socket }, createElement(Room)))
    })
    await flushTransitions()

    socket.disconnect()
    const reconnection = socket.connect()
    browserSockets[1].open()
    await reconnection
    await flushTransitions()
    browserSockets[1].serverEvent('chat/general', 'client:typing', { typing: true })
    browserSockets[1].serverEvent('chat/general', 'presence:update', presenceUpdate('chat/general'))

    assert.deepEqual(received, { whispers: 1, here: 1 })
    await act(async () => renderer.unmount())
    socket.disconnect()
  })

  test('Vue keeps whisper and here() callbacks of a leased channel across disconnect', async ({ assert, cleanup }) => {
    const { browserSockets, restore } = installBrowserWebSocket()
    cleanup(restore)

    const socket = new Socket<AppSocket>({ url: 'ws://example.test', autoReconnect: false })
    const connection = socket.connect()
    browserSockets[0].open()
    await connection
    const received = { whispers: 0, here: 0 }

    const app = mountVue(socket, () => {
      const channel = vue.useChannel('chat/:room', { room: 'general' })
      watch(
        channel,
        (current) => {
          current?.listenForWhisper('typing', () => received.whispers++)
          current?.here(() => received.here++)
        },
        { immediate: true },
      )
    })

    await flushTransitions()

    socket.disconnect()
    const reconnection = socket.connect()
    browserSockets[1].open()
    await reconnection
    await flushTransitions()
    browserSockets[1].serverEvent('chat/general', 'client:typing', { typing: true })
    browserSockets[1].serverEvent('chat/general', 'presence:update', presenceUpdate('chat/general'))

    assert.deepEqual(received, { whispers: 1, here: 1 })
    app.unmount()
    socket.disconnect()
  })

  test('React stops a legacy component that unsubscribes from a channel a hook also holds', async ({
    assert,
    cleanup,
  }) => {
    const { browserSockets, restore } = installBrowserWebSocket()
    cleanup(restore)
    cleanup(replaceGlobal('IS_REACT_ACT_ENVIRONMENT', true))

    const socket = new Socket<AppSocket>({ url: 'ws://example.test', autoReconnect: false })
    const connection = socket.connect()
    browserSockets[0].open()
    await connection
    const received = { hook: 0, legacy: 0 }

    function Feed() {
      react.useChannelEvent('chat/:room', { room: 'general' }, 'message', () => received.hook++)

      return null
    }

    function Legacy() {
      useEffect(() => {
        const channel = socket.channel('chat/:room', { room: 'general' })
        channel.listen('message', () => received.legacy++)
        channel.subscribe().catch(() => {})

        return () => void channel.unsubscribe().catch(() => {})
      }, [])

      return null
    }

    const render = (legacy: boolean) =>
      createElement(react.SocketProvider, { socket }, createElement(Feed), legacy ? createElement(Legacy) : null)

    const counts: number[] = []

    const deliver = () => {
      const before = received.legacy
      browserSockets[0].serverEvent('chat/general', 'message', null)
      counts.push(received.legacy - before)
    }

    let renderer!: ReactTestRenderer
    await act(async () => {
      renderer = create(render(true))
    })
    await flushTransitions()
    deliver()
    await act(async () => renderer.update(render(false)))
    await flushTransitions()
    deliver()
    await act(async () => renderer.update(render(true)))
    await flushTransitions()
    deliver()

    assert.deepEqual(counts, [1, 0, 1])
    assert.equal(received.hook, 3)
    await act(async () => renderer.unmount())
    socket.disconnect()
  })

  test('Vue stops a legacy component that unsubscribes from a channel a hook also holds', async ({
    assert,
    cleanup,
  }) => {
    const { browserSockets, restore } = installBrowserWebSocket()
    cleanup(restore)

    const socket = new Socket<AppSocket>({ url: 'ws://example.test', autoReconnect: false })
    const connection = socket.connect()
    browserSockets[0].open()
    await connection
    const received = { hook: 0, legacy: 0 }

    const feed = mountVue(socket, () => {
      vue.useChannelEvent('chat/:room', { room: 'general' }, 'message', () => received.hook++)
    })

    const mountLegacy = () =>
      mountVue(socket, () => {
        const channel = socket.channel('chat/:room', { room: 'general' })
        onMounted(() => {
          channel.listen('message', () => received.legacy++)
          channel.subscribe().catch(() => {})
        })
        onUnmounted(() => void channel.unsubscribe().catch(() => {}))
      })

    const counts: number[] = []

    const deliver = () => {
      const before = received.legacy
      browserSockets[0].serverEvent('chat/general', 'message', null)
      counts.push(received.legacy - before)
    }

    let legacy = mountLegacy()
    await flushTransitions()
    deliver()
    legacy.unmount()
    await flushTransitions()
    deliver()
    legacy = mountLegacy()
    await flushTransitions()
    deliver()

    assert.deepEqual(counts, [1, 0, 1])
    assert.equal(received.hook, 3)
    legacy.unmount()
    feed.unmount()
    socket.disconnect()
  })

  test('Vue releases its channel lease on unmount', async ({ assert, cleanup }) => {
    const { browserSockets, restore } = installBrowserWebSocket()
    cleanup(restore)

    const socket = new Socket<AppSocket>({ url: 'ws://example.test', autoReconnect: false })
    const connection = socket.connect()
    browserSockets[0].open()
    await connection

    const app = mountVue(socket, () => {
      vue.useChannel('chat/:room', { room: 'general' })
    })

    await flushTransitions()
    const channel = socket.channel('chat/:room', { room: 'general' })
    assert.isTrue(channel.active)

    app.unmount()
    await flushTransitions()

    assert.isFalse(channel.subscribed)
    assert.deepEqual(browserSockets[0].requests, ['subscribe', 'unsubscribe'])
    socket.disconnect()
  })
})
