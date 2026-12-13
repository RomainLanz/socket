import { Bus } from '@boringnode/bus'
import { memory } from '@boringnode/bus/transports/memory'
import { test } from '@japa/runner'
import { PRESENCE_DATA_KEY } from '../src/presence_manager.js'
import { DEFAULT_RETRY_QUEUE_MAX_SIZE, SocketBus } from '../src/socket_bus.js'
import { present } from './helpers/present.js'
import type { Serializable, Transport } from '@boringnode/bus/types/core'

/**
 * Transport double whose publications fail until `available` is set. It records
 * the event name of each delivered message.
 */
class FlakyTransport implements Transport {
  available = false
  events: unknown[] = []
  reconnect?: () => Promise<void> | void

  setId() {
    return this
  }

  onReconnect(callback: () => Promise<void> | void) {
    this.reconnect = callback
  }

  async publish(_channel: string, message: Serializable) {
    if (!this.available) {
      throw new Error('transport unavailable')
    }

    const isObject = typeof message === 'object' && message !== null && !Array.isArray(message)
    this.events.push(isObject ? message.event : undefined)
  }

  async subscribe() {}
  async unsubscribe() {}
  async disconnect() {}
}

test.group('SocketBus', () => {
  test('rejects invalid retry queue limits before creating a transport', ({ assert }) => {
    let transports = 0

    const driver = () => {
      transports++

      return memory()()
    }

    assert.throws(
      () =>
        new SocketBus(
          { driver, retryQueue: { maxSize: 0 } },
          { channel() {}, broadcast() {}, presenceSockets: () => [] },
        ),
      'transport.retryQueue.maxSize must be a positive integer or null',
    )
    // A transport created before the throw would hold its connections open.
    assert.equal(transports, 0)
  })

  test('bounds failed transport publications by default ({case})')
    .with([
      { case: 'retryQueue omitted', retryQueue: undefined },
      { case: 'maxSize undefined', retryQueue: { maxSize: undefined } },
    ])
    .run(async ({ assert }, { retryQueue }) => {
      const transport = new FlakyTransport()

      const bus = new SocketBus(
        { driver: () => transport, retryQueue },
        { channel() {}, broadcast() {}, presenceSockets: () => [] },
      )

      for (let index = 0; index <= DEFAULT_RETRY_QUEUE_MAX_SIZE; index++) {
        bus.publishBroadcast(`event:${index}`, null)
      }

      await new Promise<void>((resolve) => setImmediate(resolve))

      transport.available = true
      await transport.reconnect?.()

      assert.lengthOf(transport.events, DEFAULT_RETRY_QUEUE_MAX_SIZE)
      assert.equal(transport.events[0], 'event:1')
      assert.equal(transport.events.at(-1), `event:${DEFAULT_RETRY_QUEUE_MAX_SIZE}`)

      await bus.close()
    })

  test('passes an explicit retry queue limit to the transport bus', async ({ assert }) => {
    const transport = new FlakyTransport()

    const bus = new SocketBus(
      { driver: () => transport, retryQueue: { maxSize: 2 } },
      { channel() {}, broadcast() {}, presenceSockets: () => [] },
    )

    bus.publishBroadcast('first', null)
    bus.publishBroadcast('second', null)
    bus.publishBroadcast('third', null)
    await new Promise<void>((resolve) => setImmediate(resolve))

    transport.available = true
    await transport.reconnect?.()

    assert.deepEqual(transport.events, ['second', 'third'])

    await bus.close()
  })

  test('keeps queued publications when a duplicate reaches a full queue', async ({ assert }) => {
    const transport = new FlakyTransport()

    const bus = new SocketBus(
      { driver: () => transport, retryQueue: { maxSize: 2 } },
      { channel() {}, broadcast() {}, presenceSockets: () => [] },
    )

    bus.publishBroadcast('first', null)
    bus.publishBroadcast('second', null)
    bus.publishBroadcast('second', null)
    await new Promise<void>((resolve) => setImmediate(resolve))

    transport.available = true
    await transport.reconnect?.()

    assert.deepEqual(transport.events, ['first', 'second'])

    await bus.close()
  })

  test('drains failed publications when the transport reconnects, not on a timer, with retryInterval {case}')
    .with([
      { case: 'unset', retryInterval: undefined },
      { case: 'false', retryInterval: false as const },
      { case: '0', retryInterval: 0 },
      { case: "'0ms'", retryInterval: '0ms' },
      { case: "'0s'", retryInterval: '0s' },
    ])
    .run(async ({ assert, cleanup }, { retryInterval }) => {
      const transport = new FlakyTransport()

      const bus = new SocketBus(
        { driver: () => transport, retryQueue: { retryInterval } },
        { channel() {}, broadcast() {}, presenceSockets: () => [] },
      )

      cleanup(() => bus.close())

      bus.publishBroadcast('queued', null)
      await new Promise<void>((resolve) => setImmediate(resolve))
      transport.available = true
      await new Promise((resolve) => setTimeout(resolve, 1500))

      assert.deepEqual(transport.events, [])

      // Like the Redis transport's `ready` event once Redis is back.
      await transport.reconnect?.()
      assert.deepEqual(transport.events, ['queued'])
    })
    .timeout(5000)

  test('accepts nested serializable payloads and repeated references', async () => {
    const shared = { enabled: true }
    const bus = new SocketBus({ driver: memory() }, { channel() {}, broadcast() {}, presenceSockets: () => [] })

    bus.publishBroadcast('valid', { values: [null, 'value', 42, false, shared], shared })
    await bus.close()
  })

  test('ignores malformed routing messages', async ({ assert, cleanup }) => {
    const channel = `socket-bus-malformed-${crypto.randomUUID()}`
    const driver = memory()
    let received = 0

    const bus = new SocketBus(
      { driver, channel },
      {
        channel() {
          received++
        },
        broadcast() {},
        presenceSockets: () => [],
      },
    )

    const publisher = new Bus(driver())
    cleanup(async () => {
      await Promise.all([bus.close(), publisher.disconnect()])
    })
    await bus.start()

    await publisher.publish(channel, null)
    await publisher.publish(channel, {
      type: 'channel:event',
      origin: 'other',
      channel: 42,
      event: 'message',
      data: null,
      except: [],
    })
    await new Promise((resolve) => setTimeout(resolve, 10))

    assert.equal(received, 0)
  })

  test('ignores malformed presence responses without leaving requests pending', async ({ assert, cleanup }) => {
    const channel = `socket-bus-malformed-presence-${crypto.randomUUID()}`
    const driver = memory()

    const responder = new SocketBus(
      { driver, channel },
      {
        channel() {},
        broadcast() {},
        presenceSockets: () => new Array(1),
      },
    )

    const requester = new SocketBus(
      { driver, channel, presenceTimeout: 10 },
      { channel() {}, broadcast() {}, presenceSockets: () => [] },
    )

    cleanup(async () => {
      await Promise.all([responder.close(), requester.close()])
    })
    await responder.start()
    await requester.start()

    const sockets = await requester.fetchPresenceSockets('chat')
    assert.deepEqual(sockets, [])
  })

  test('restores presence dates and custom fields', async ({ assert, cleanup }) => {
    const channel = `socket-bus-presence-${crypto.randomUUID()}`
    const driver = memory()

    const responder = new SocketBus(
      { driver, channel },
      {
        channel() {},
        broadcast() {},
        presenceSockets: () => [
          {
            id: 'socket-1',
            data: {
              [PRESENCE_DATA_KEY]: {
                chat: {
                  id: 'user-1',
                  joinedAt: '2026-07-31T12:00:00.000Z',
                  role: 'admin',
                },
              },
            },
          },
        ],
      },
    )

    const requester = new SocketBus(
      { driver, channel, presenceTimeout: 20 },
      { channel() {}, broadcast() {}, presenceSockets: () => [] },
    )

    cleanup(async () => {
      await Promise.all([responder.close(), requester.close()])
    })
    await responder.start()
    await requester.start()

    const sockets = await requester.fetchPresenceSockets('chat')
    const user = present(sockets[0].data[PRESENCE_DATA_KEY]?.chat)

    assert.instanceOf(user.joinedAt, Date)
    assert.equal(user.joinedAt.toISOString(), '2026-07-31T12:00:00.000Z')
    assert.equal(user.role, 'admin')
    assert.notProperty(user, 'name')
  })
})
