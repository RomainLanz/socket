import { test } from '@japa/runner'
import { BaseChannel } from '../src/base_channel.js'
import { ChannelRouter } from '../src/channel_router.js'
import { ChannelSubscriptions, type ChannelSubscribeAck } from '../src/channel_subscriptions.js'
import { onMessage } from '../src/decorators.js'
import {
  PRESENCE_DATA_KEY,
  PresenceManager,
  type PresenceData,
  type PresenceSocket,
  type PresenceUser,
} from '../src/presence_manager.js'
import { isRecord } from '../src/shared_types.js'
import { makeAuthenticatedSocket, type TestUser } from './helpers/authenticated_socket.js'
import { RecordingLogger } from './helpers/logger.js'
import { present } from './helpers/present.js'
import { SocketService } from './helpers/socket_service.js'
import type { AuthenticatedSocket } from '../src/types.js'

interface RecordedBroadcast {
  channelName: string
  event: string
  except?: string
  /** Sockets subscribed to the channel when the event was emitted. */
  recipients: string[]
}

/** A socket service that records each channel emission with the sockets it would reach. */
class RecordingSocketService extends SocketService<TestUser> {
  readonly broadcasts: RecordedBroadcast[] = []
  subscribersOf: (channelName: string) => string[] = () => []

  override to(channelName: string) {
    const record = (event: string, except?: string) => {
      const recipients = this.subscribersOf(channelName).filter((socketId) => socketId !== except)
      this.broadcasts.push({ channelName, event, except, recipients })
    }

    return {
      emit: (event: string) => record(event),
      except: (socketId: string) => ({ emit: (event: string) => record(event, socketId) }),
    }
  }
}

/** Checks that an ack carries a presence snapshot rather than data returned by authorize(). */
function isPresenceData(value: unknown): value is PresenceData {
  return (
    isRecord(value) &&
    typeof value.channel === 'string' &&
    Array.isArray(value.users) &&
    typeof value.count === 'number'
  )
}

/** Returns the presence snapshot of a subscribe ack, or fails the test when it has none. */
function ackPresence(ack: ChannelSubscribeAck): PresenceData {
  if (!isPresenceData(ack.presenceData)) {
    throw new Error('Expected the ack to carry a presence snapshot')
  }

  return ack.presenceData
}

/** Returns the presence entry a socket stores for a channel. */
function storedPresence(socket: PresenceSocket, channelName: string): PresenceUser {
  return present(socket.data[PRESENCE_DATA_KEY]?.[channelName])
}

test.group('channel subscriptions', () => {
  test('create a durable subscription used for message dispatch and leave', async ({ assert }) => {
    class ChatChannel extends BaseChannel {
      static pattern = 'chat/:roomId'
      static leftParams: string[] = []

      @onMessage('message')
      message(_socket: unknown, data: unknown) {
        return { roomId: this.params.roomId, data }
      }

      async onLeave(_socket: unknown, ...params: string[]) {
        ChatChannel.leftParams = params
      }
    }

    const router = new ChannelRouter()
    router.register(ChatChannel)

    const socket = makeAuthenticatedSocket()

    const subscriptions = new ChannelSubscriptions({
      socketService: new RecordingSocketService(),
      channelRouter: router,
      logger: new RecordingLogger(),
    })

    const subscription = await subscriptions.subscribe(socket, 'chat/general')
    assert.deepEqual(subscription, {
      created: true,
      ack: {
        ok: true,
        presenceData: null,
      },
    })

    assert.equal(subscriptions.subscriptionCountFor(socket.id), 1)
    assert.deepEqual(subscriptions.getSocketIds('chat/general'), [socket.id])

    const reply = await subscriptions.handleMessage(socket, {
      channel: 'chat/general',
      event: 'message',
      data: 'hello',
    })

    assert.deepEqual(reply, {
      ok: true,
      data: { roomId: 'general', data: 'hello' },
    })

    const left = await subscriptions.leave(socket, 'chat/general')
    assert.isTrue(left)

    assert.deepEqual(ChatChannel.leftParams, ['general'])
    assert.equal(subscriptions.subscriptionCountFor(socket.id), 0)
    assert.deepEqual(subscriptions.getSocketIds('chat/general'), [])

    const secondReply = await subscriptions.handleMessage(socket, {
      channel: 'chat/general',
      event: 'message',
    })

    assert.deepEqual(secondReply, { ok: false, error: 'Not subscribed' })

    const secondLeft = await subscriptions.leave(socket, 'chat/general')
    assert.isFalse(secondLeft)

    await subscriptions.subscribe(socket, 'chat/general')
    assert.deepEqual(subscriptions.getSocketIds('chat/general'), [socket.id])

    await subscriptions.release(socket)
    assert.deepEqual(subscriptions.getSocketIds('chat/general'), [])
  })

  test('removes the durable subscription before best-effort leave cleanup', async ({ assert }) => {
    const leaveStarted = Promise.withResolvers<void>()
    const finishLeave = Promise.withResolvers<void>()

    class SlowLeaveChannel extends BaseChannel {
      static pattern = 'slow-leave/:roomId'

      @onMessage('message')
      message() {
        return 'handled'
      }

      async onLeave() {
        leaveStarted.resolve()
        await finishLeave.promise
        throw new Error('cleanup failed')
      }
    }

    const router = new ChannelRouter()
    router.register(SlowLeaveChannel)
    const logger = new RecordingLogger()
    const socket = makeAuthenticatedSocket()

    const subscriptions = new ChannelSubscriptions({
      socketService: new RecordingSocketService(),
      channelRouter: router,
      logger,
    })

    await subscriptions.subscribe(socket, 'slow-leave/general')
    const leaving = subscriptions.leave(socket, 'slow-leave/general')
    await leaveStarted.promise

    assert.equal(subscriptions.subscriptionCountFor(socket.id), 0)
    assert.deepEqual(subscriptions.getSocketIds('slow-leave/general'), [])

    const reply = await subscriptions.handleMessage(socket, {
      channel: 'slow-leave/general',
      event: 'message',
    })

    assert.deepEqual(reply, { ok: false, error: 'Not subscribed' })
    assert.deepEqual(
      subscriptions.relayWhisper(socket, {
        channel: 'slow-leave/general',
        event: 'typing',
      }),
      { ok: false, error: 'Not subscribed' },
    )

    finishLeave.resolve()

    const leavingResult = await leaving
    assert.isTrue(leavingResult)
    assert.lengthOf(logger.warnings, 1)

    const left = await subscriptions.leave(socket, 'slow-leave/general')
    assert.isFalse(left)
  })

  test('removes presence membership before waiting for another channel operation', async ({ assert }) => {
    const secondJoinStarted = Promise.withResolvers<void>()
    const finishSecondJoin = Promise.withResolvers<void>()

    class PresenceChannel extends BaseChannel {
      static pattern = 'serialized-presence/:roomId'
      static options = { presence: true }

      getPresenceInfo(socket: AuthenticatedSocket<TestUser>) {
        return { id: socket.id, data: { name: socket.id } }
      }

      async onJoin(socket: AuthenticatedSocket<TestUser>) {
        if (socket.id === 'socket-2') {
          secondJoinStarted.resolve()
          await finishSecondJoin.promise
        }
      }
    }

    const router = new ChannelRouter()
    router.register(PresenceChannel)
    const presence = new PresenceManager()
    const firstSocket = makeAuthenticatedSocket('socket-1')
    const secondSocket = makeAuthenticatedSocket('socket-2')

    const subscriptions = new ChannelSubscriptions({
      socketService: new RecordingSocketService(),
      channelRouter: router,
      logger: new RecordingLogger(),
      presenceManager: presence,
    })

    await subscriptions.subscribe(firstSocket, 'serialized-presence/general')
    const secondSubscribe = subscriptions.subscribe(secondSocket, 'serialized-presence/general')
    await secondJoinStarted.promise

    const firstLeave = subscriptions.leave(firstSocket, 'serialized-presence/general')

    assert.equal(subscriptions.subscriptionCountFor(firstSocket.id), 0)
    assert.deepEqual(subscriptions.getSocketIds('serialized-presence/general'), [])

    const reply = await subscriptions.handleMessage(firstSocket, {
      channel: 'serialized-presence/general',
      event: 'message',
    })

    assert.deepEqual(reply, { ok: false, error: 'Not subscribed' })

    finishSecondJoin.resolve()

    const secondSubscribeResult = await secondSubscribe
    assert.isTrue(secondSubscribeResult.created)

    const firstLeaveResult = await firstLeave
    assert.isTrue(firstLeaveResult)
    assert.deepEqual(subscriptions.getSocketIds('serialized-presence/general'), [secondSocket.id])
  })

  test('does not serialize non-presence joins for the same channel', async ({ assert }) => {
    const firstJoinStarted = Promise.withResolvers<void>()
    const releaseFirstJoin = Promise.withResolvers<void>()

    class ChatChannel extends BaseChannel {
      static pattern = 'concurrent/:roomId'

      async onJoin(socket: AuthenticatedSocket<TestUser>) {
        if (socket.id === 'socket-1') {
          firstJoinStarted.resolve()
          await releaseFirstJoin.promise
        }
      }
    }

    const router = new ChannelRouter()
    router.register(ChatChannel)

    const subscriptions = new ChannelSubscriptions({
      socketService: new RecordingSocketService(),
      channelRouter: router,
      logger: new RecordingLogger(),
    })

    const firstSubscription = subscriptions.subscribe(makeAuthenticatedSocket('socket-1'), 'concurrent/general')
    await firstJoinStarted.promise

    const secondSubscription = subscriptions.subscribe(makeAuthenticatedSocket('socket-2'), 'concurrent/general')

    const secondCompletedFirst = await Promise.race([
      secondSubscription.then(() => true),
      new Promise<false>((resolve) => setTimeout(() => resolve(false), 20)),
    ])

    releaseFirstJoin.resolve()
    await firstSubscription

    assert.isTrue(secondCompletedFirst)
  })

  test('limits retained subscriptions and channel name length', async ({ assert }) => {
    class ChatChannel extends BaseChannel {
      static pattern = 'chat/:roomId'
    }

    const router = new ChannelRouter()
    router.register(ChatChannel)
    const socket = makeAuthenticatedSocket()

    const subscriptions = new ChannelSubscriptions({
      socketService: new RecordingSocketService(),
      channelRouter: router,
      logger: new RecordingLogger(),
      limits: { maxSubscriptionsPerSocket: 1, maxChannelNameLength: 12 },
    })

    const subscription = await subscriptions.subscribe(socket, 'chat/first')
    assert.isTrue(subscription.created)

    const secondSubscription = await subscriptions.subscribe(socket, 'chat/second')
    assert.deepEqual(secondSubscription, {
      ack: { ok: false, error: 'Socket subscription limit exceeded' },
      created: false,
    })

    const thirdSubscription = await subscriptions.subscribe(socket, 'chat/name-too-long')
    assert.deepEqual(thirdSubscription, {
      ack: { ok: false, error: 'Channel name is too long' },
      created: false,
    })

    const duplicate = await subscriptions.subscribe(socket, 'chat/first')
    assert.isFalse(duplicate.created)
    assert.isTrue(duplicate.ack.ok)
  })

  test('inherits decorated handlers, lets children override events, and binds this', async ({ assert }) => {
    class ParentChannel extends BaseChannel {
      static pattern = 'decorated/:roomId'

      @onMessage('inherited')
      inherited() {
        return `parent:${this.params.roomId}`
      }

      @onMessage('overridden')
      overridden() {
        return 'parent'
      }
    }

    class ChildChannel extends ParentChannel {
      prefix = 'child'

      @onMessage('overridden')
      override overridden() {
        return `${this.prefix}:${this.params.roomId}`
      }
    }

    const router = new ChannelRouter()
    router.register(ChildChannel)
    const socket = makeAuthenticatedSocket()

    const subscriptions = new ChannelSubscriptions({
      socketService: new RecordingSocketService(),
      channelRouter: router,
      logger: new RecordingLogger(),
    })

    await subscriptions.subscribe(socket, 'decorated/general')

    const reply = await subscriptions.handleMessage(socket, {
      channel: 'decorated/general',
      event: 'inherited',
    })

    assert.deepEqual(reply, { ok: true, data: 'parent:general' })

    const secondReply = await subscriptions.handleMessage(socket, {
      channel: 'decorated/general',
      event: 'overridden',
    })

    assert.deepEqual(secondReply, { ok: true, data: 'child:general' })
  })

  test('release removes every subscription before running leave hooks', async ({ assert }) => {
    class ChatChannel extends BaseChannel {
      static pattern = 'chat/:roomId'
      static leftChannels: string[] = []

      async onLeave(_socket: unknown) {
        ChatChannel.leftChannels.push(this.params.roomId)
      }
    }

    const router = new ChannelRouter()
    router.register(ChatChannel)

    const socket = makeAuthenticatedSocket()

    const subscriptions = new ChannelSubscriptions({
      socketService: new RecordingSocketService(),
      channelRouter: router,
      logger: new RecordingLogger(),
    })

    await subscriptions.subscribe(socket, 'chat/general')
    await subscriptions.subscribe(socket, 'chat/random')

    const leaving = subscriptions.release(socket)

    assert.equal(subscriptions.subscriptionCountFor(socket.id), 0)
    assert.deepEqual(subscriptions.getSocketIds('chat/general'), [])
    assert.deepEqual(subscriptions.getSocketIds('chat/random'), [])
    await leaving
    assert.sameMembers(ChatChannel.leftChannels, ['general', 'random'])
  })

  test('rollback durable membership and presence when join fails', async ({ assert }) => {
    class FailingPresenceChannel extends BaseChannel {
      static pattern = 'presence/:roomId'
      static options = { presence: true }

      getPresenceInfo() {
        return { id: 'user-1', data: { name: 'Ada' } }
      }

      async onJoin() {
        throw new Error('boom')
      }
    }

    const router = new ChannelRouter()
    router.register(FailingPresenceChannel)

    const socket = makeAuthenticatedSocket()
    const presence = new PresenceManager()
    const socketService = new RecordingSocketService()

    const subscriptions = new ChannelSubscriptions({
      socketService,
      channelRouter: router,
      logger: new RecordingLogger(),
      presenceManager: presence,
    })

    socketService.subscribersOf = (channelName) => subscriptions.getSocketIds(channelName)

    const subscription = await subscriptions.subscribe(socket, 'presence/general')
    assert.deepEqual(subscription, {
      created: false,
      ack: {
        ok: false,
        error: 'Join failed',
      },
    })

    assert.equal(subscriptions.subscriptionCountFor(socket.id), 0)
    assert.deepEqual(subscriptions.getSocketIds('presence/general'), [])

    const count = await presence.count('presence/general')
    assert.equal(count, 0)
  })

  test('rollback presence when distributed snapshot fails during join', async ({ assert }) => {
    class PresenceChannel extends BaseChannel {
      static pattern = 'presence/:roomId'
      static options = { presence: true }

      getPresenceInfo() {
        return { id: 'user-1', data: { name: 'Ada' } }
      }
    }

    const router = new ChannelRouter()
    router.register(PresenceChannel)

    const socket = makeAuthenticatedSocket()
    const presence = new PresenceManager()
    presence.setSocketFetcher(async () => {
      throw new Error('distributed snapshot timeout')
    })

    const socketService = new RecordingSocketService()

    const subscriptions = new ChannelSubscriptions({
      socketService,
      channelRouter: router,
      logger: new RecordingLogger(),
      presenceManager: presence,
    })

    const subscription = await subscriptions.subscribe(socket, 'presence/general')
    assert.deepEqual(subscription, {
      created: false,
      ack: {
        ok: false,
        error: 'Join failed',
      },
    })

    assert.equal(subscriptions.subscriptionCountFor(socket.id), 0)
    assert.deepEqual(subscriptions.getSocketIds('presence/general'), [])
    assert.isFalse(presence.hasLocal('presence/general', socket.id))
    assert.deepEqual(socket.raw.data, {})
  })

  test('failed joins are not durable and may be retried', async ({ assert }) => {
    class FlakyChannel extends BaseChannel {
      static pattern = 'flaky/:roomId'
      static shouldFail = true
      static joinCount = 0

      async onJoin() {
        FlakyChannel.joinCount += 1

        if (FlakyChannel.shouldFail) {
          throw new Error('boom')
        }
      }
    }

    const router = new ChannelRouter()
    router.register(FlakyChannel)

    const socket = makeAuthenticatedSocket()

    const subscriptions = new ChannelSubscriptions({
      socketService: new RecordingSocketService(),
      channelRouter: router,
      logger: new RecordingLogger(),
    })

    const failed = await subscriptions.subscribe(socket, 'flaky/general')

    FlakyChannel.shouldFail = false

    const retried = await subscriptions.subscribe(socket, 'flaky/general')

    assert.deepEqual(failed, {
      created: false,
      ack: {
        ok: false,
        error: 'Join failed',
      },
    })

    assert.equal(subscriptions.subscriptionCountFor(socket.id), 1)
    assert.isTrue(retried.created)
    assert.isTrue(retried.ack.ok)
    assert.equal(FlakyChannel.joinCount, 2)
    assert.deepEqual(subscriptions.getSocketIds('flaky/general'), [socket.id])
  })

  test('join failure after presence add leaves no broadcast target for the failed socket', async ({ assert }) => {
    class PresenceChannel extends BaseChannel {
      static pattern = 'presence-targets/:roomId'
      static options = { presence: true }

      getPresenceInfo(socket: AuthenticatedSocket<TestUser>) {
        return { id: socket.getUserOrFail().id, data: { name: socket.getUserOrFail().fullName } }
      }

      async onMemberJoin(socket: AuthenticatedSocket<TestUser>) {
        if (socket.id === 'socket-2') {
          throw new Error('boom')
        }
      }
    }

    const router = new ChannelRouter()
    router.register(PresenceChannel)

    const firstSocket = makeAuthenticatedSocket('socket-1')
    const secondSocket = makeAuthenticatedSocket('socket-2', { id: 'user-2', fullName: 'Grace' })
    const presence = new PresenceManager()
    const socketService = new RecordingSocketService()

    const subscriptions = new ChannelSubscriptions({
      socketService,
      channelRouter: router,
      logger: new RecordingLogger(),
      presenceManager: presence,
    })

    socketService.subscribersOf = (channelName) => subscriptions.getSocketIds(channelName)

    await subscriptions.subscribe(firstSocket, 'presence-targets/general')

    const failed = await subscriptions.subscribe(secondSocket, 'presence-targets/general')

    assert.deepEqual(failed, {
      created: false,
      ack: {
        ok: false,
        error: 'Join failed',
      },
    })

    assert.deepEqual(subscriptions.getSocketIds('presence-targets/general'), [firstSocket.id])
    assert.equal(subscriptions.subscriptionCountFor(secondSocket.id), 0)
    assert.isFalse(presence.hasLocal('presence-targets/general', secondSocket.id))

    const count = await presence.count('presence-targets/general')
    assert.equal(count, 1)
    // The failure is answered after the leave hooks, which announced the removal.
    assert.deepInclude(socketService.broadcasts.at(-1), {
      event: 'presence:update',
      recipients: [firstSocket.id],
    })

    assert.notInclude(
      socketService.broadcasts.flatMap((broadcast) => broadcast.recipients),
      secondSocket.id,
    )
  })

  test('presence channels require getPresenceInfo', async ({ assert }) => {
    class PresenceChannel extends BaseChannel {
      static pattern = 'presence/:roomId'
      static options = { presence: true }
    }

    const router = new ChannelRouter()
    router.register(PresenceChannel)

    const socket = makeAuthenticatedSocket()
    const presence = new PresenceManager()
    const socketService = new RecordingSocketService()

    const subscriptions = new ChannelSubscriptions({
      socketService,
      channelRouter: router,
      logger: new RecordingLogger(),
      presenceManager: presence,
    })

    const subscription = await subscriptions.subscribe(socket, 'presence/general')
    assert.deepEqual(subscription, {
      created: false,
      ack: {
        ok: false,
        error: 'Presence channels must implement getPresenceInfo(socket)',
      },
    })

    assert.equal(subscriptions.subscriptionCountFor(socket.id), 0)
    assert.isFalse(presence.hasLocal('presence/general', socket.id))
    assert.deepEqual(socket.raw.data, {})
  })

  test('duplicate subscribe returns current presence snapshot without joining again', async ({ assert }) => {
    class PresenceChannel extends BaseChannel {
      static pattern = 'online/:roomId'
      static options = { presence: true }
      static joinCount = 0

      getPresenceInfo() {
        return { id: 'user-1' }
      }

      async onJoin() {
        PresenceChannel.joinCount += 1
      }
    }

    const router = new ChannelRouter()
    router.register(PresenceChannel)

    const socket = makeAuthenticatedSocket()
    const presence = new PresenceManager()

    const subscriptions = new ChannelSubscriptions({
      socketService: new RecordingSocketService(),
      channelRouter: router,
      logger: new RecordingLogger(),
      presenceManager: presence,
    })

    const first = await subscriptions.subscribe(socket, 'online/general')

    const second = await subscriptions.subscribe(socket, 'online/general')

    assert.isTrue(first.created)
    assert.isTrue(first.ack.ok)
    assert.isFalse(second.created)
    assert.isTrue(second.ack.ok)
    assert.equal(second.ack.presenceData?.count, 1)
    assert.equal(PresenceChannel.joinCount, 1)
  })

  test('keeps an existing subscription when its refreshed presence ack is not serializable', async ({ assert }) => {
    class PresenceChannel extends BaseChannel {
      static pattern = 'online/:roomId'
      static options = { presence: true }

      getPresenceInfo() {
        return { id: 'user-1', data: { name: 'Ada' } }
      }
    }

    const router = new ChannelRouter()
    router.register(PresenceChannel)
    const socket = makeAuthenticatedSocket()
    const presence = new PresenceManager()
    const logger = new RecordingLogger()

    const subscriptions = new ChannelSubscriptions({
      socketService: new RecordingSocketService(),
      channelRouter: router,
      logger,
      presenceManager: presence,
    })

    const subscription = await subscriptions.subscribe(socket, 'online/general')
    assert.isTrue(subscription.created)
    storedPresence(socket.raw, 'online/general').counter = 1n

    const secondSubscription = await subscriptions.subscribe(socket, 'online/general')
    assert.deepEqual(secondSubscription, {
      ack: { ok: false, error: 'Subscription response is not serializable' },
      created: false,
    })

    assert.deepEqual(subscriptions.getSocketIds('online/general'), [socket.id])
    assert.equal(subscriptions.subscriptionCountFor(socket.id), 1)
    assert.lengthOf(logger.warnings, 1)
  })

  test('presence snapshots preserve custom member fields', async ({ assert }) => {
    class PresenceChannel extends BaseChannel {
      static pattern = 'team/:teamId'
      static options = { presence: true }

      getPresenceInfo() {
        return {
          id: 'user-1',
          data: {
            name: 'Ada',
            avatarUrl: 'https://example.com/ada.png',
            role: 'admin',
            activity: {
              lastSeen: new Date('2026-07-31T12:00:00.000Z'),
            },
          },
        }
      }
    }

    const router = new ChannelRouter()
    router.register(PresenceChannel)

    const socket = makeAuthenticatedSocket()
    const presence = new PresenceManager()

    const subscriptions = new ChannelSubscriptions({
      socketService: new RecordingSocketService(),
      channelRouter: router,
      logger: new RecordingLogger(),
      presenceManager: presence,
    })

    const result = await subscriptions.subscribe(socket, 'team/core')
    const member = ackPresence(result.ack).users[0]

    assert.isTrue(result.ack.ok)
    assert.equal(member?.id, 'user-1')
    assert.equal(member?.name, 'Ada')
    assert.equal(member?.avatarUrl, 'https://example.com/ada.png')
    assert.equal(member?.role, 'admin')
    assert.deepEqual(member?.activity, { lastSeen: new Date('2026-07-31T12:00:00.000Z') })
    assert.instanceOf(member?.joinedAt, Date)
  })

  test('presence snapshots include members returned by the distributed socket fetcher', async ({ assert }) => {
    class PresenceChannel extends BaseChannel {
      static pattern = 'distributed/:roomId'
      static options = { presence: true }

      getPresenceInfo(socket: AuthenticatedSocket<TestUser>) {
        return {
          id: socket.getUserOrFail().id,
          data: { name: socket.getUserOrFail().fullName },
        }
      }
    }

    const router = new ChannelRouter()
    router.register(PresenceChannel)

    const socket = makeAuthenticatedSocket('socket-1')
    const remoteRawSocket: PresenceSocket = { id: 'socket-2', data: {} }
    const presence = new PresenceManager()

    presence.join('distributed/general', remoteRawSocket, {
      id: 'user-2',
      data: { name: 'Grace' },
    })
    presence.setSocketFetcher(async () => {
      return [socket.raw, remoteRawSocket]
    })

    const subscriptions = new ChannelSubscriptions({
      socketService: new RecordingSocketService(),
      channelRouter: router,
      logger: new RecordingLogger(),
      presenceManager: presence,
    })

    const result = await subscriptions.subscribe(socket, 'distributed/general')
    const presenceData = ackPresence(result.ack)

    assert.isTrue(result.ack.ok)
    assert.equal(presenceData?.count, 2)
    assert.sameDeepMembers(presenceData?.users.map((user) => ({ id: user.id, name: user.name })) ?? [], [
      { id: 'user-1', name: 'Ada' },
      { id: 'user-2', name: 'Grace' },
    ])
  })

  test('deduplicates presence and member hooks across sockets for the same user', async ({ assert }) => {
    class PresenceChannel extends BaseChannel {
      static pattern = 'multi-tab/:roomId'
      static options = { presence: true }
      static memberJoins = 0
      static memberLeaves = 0
      static joins = 0
      static leaves = 0

      getPresenceInfo(socket: AuthenticatedSocket<TestUser>) {
        return { id: socket.getUserOrFail().id, data: { name: socket.getUserOrFail().fullName } }
      }

      async onMemberJoin() {
        PresenceChannel.memberJoins += 1
      }

      async onMemberLeave() {
        PresenceChannel.memberLeaves += 1
      }

      async onJoin() {
        PresenceChannel.joins += 1
      }

      async onLeave() {
        PresenceChannel.leaves += 1
      }
    }

    const router = new ChannelRouter()
    router.register(PresenceChannel)
    const firstSocket = makeAuthenticatedSocket('socket-1')
    const secondSocket = makeAuthenticatedSocket('socket-2', { id: 'user-1', fullName: 'Ada from another tab' })
    const presence = new PresenceManager()

    const subscriptions = new ChannelSubscriptions({
      socketService: new RecordingSocketService(),
      channelRouter: router,
      logger: new RecordingLogger(),
      presenceManager: presence,
    })

    const [, second] = await Promise.all([
      subscriptions.subscribe(firstSocket, 'multi-tab/general'),
      subscriptions.subscribe(secondSocket, 'multi-tab/general'),
    ])

    const secondPresence = ackPresence(second.ack)

    assert.equal(secondPresence.count, 1)
    assert.lengthOf(secondPresence.users, 1)
    assert.equal(secondPresence.users[0].name, 'Ada')
    assert.equal(PresenceChannel.memberJoins, 1)
    assert.equal(PresenceChannel.joins, 2)

    await subscriptions.leave(firstSocket, 'multi-tab/general')

    const count = await presence.count('multi-tab/general')
    assert.equal(count, 1)
    assert.equal(PresenceChannel.memberLeaves, 0)

    await subscriptions.leave(secondSocket, 'multi-tab/general')

    const secondCount = await presence.count('multi-tab/general')
    assert.equal(secondCount, 0)
    assert.equal(PresenceChannel.memberLeaves, 1)
    assert.equal(PresenceChannel.leaves, 2)
  })

  test('removes retained presence without recalculating member data on leave', async ({ assert }) => {
    class PresenceChannel extends BaseChannel {
      static pattern = 'stable-member/:roomId'
      static options = { presence: true }
      static presenceReads = 0
      static memberLeaves: unknown[] = []
      static leaves = 0

      getPresenceInfo() {
        PresenceChannel.presenceReads += 1

        if (PresenceChannel.presenceReads > 1) {
          throw new Error('member source is no longer available')
        }

        return { id: 'user-1', data: { name: 'Ada' } }
      }

      async onMemberLeave(_socket: unknown, member: unknown) {
        PresenceChannel.memberLeaves.push(member)
      }

      async onLeave() {
        PresenceChannel.leaves += 1
      }
    }

    const router = new ChannelRouter()
    router.register(PresenceChannel)
    const socket = makeAuthenticatedSocket()
    const presence = new PresenceManager()

    const subscriptions = new ChannelSubscriptions({
      socketService: new RecordingSocketService(),
      channelRouter: router,
      logger: new RecordingLogger(),
      presenceManager: presence,
    })

    await subscriptions.subscribe(socket, 'stable-member/general')
    await subscriptions.leave(socket, 'stable-member/general')

    assert.equal(PresenceChannel.presenceReads, 1)
    assert.deepEqual(PresenceChannel.memberLeaves, [{ id: 'user-1', name: 'Ada' }])
    assert.equal(PresenceChannel.leaves, 1)

    const count = await presence.count('stable-member/general')
    assert.equal(count, 0)
    assert.deepEqual(socket.raw.data, {})
  })

  test('deduplicates distributed presence using the earliest connection metadata', async ({ assert }) => {
    const presence = new PresenceManager()
    const first: PresenceSocket = { id: 'socket-z', data: {} }
    const second: PresenceSocket = { id: 'socket-a', data: {} }
    presence.join('distributed/general', first, {
      id: 'user-1',
      data: { name: 'First' },
    })
    presence.join('distributed/general', second, {
      id: 'user-1',
      data: { name: 'Second' },
    })

    storedPresence(first, 'distributed/general').joinedAt = new Date('2026-08-03T08:00:00.000Z')
    storedPresence(second, 'distributed/general').joinedAt = new Date('2026-08-03T09:00:00.000Z')
    presence.setSocketFetcher(async () => [second, first])

    const snapshot = await presence.snapshot('distributed/general')

    assert.equal(snapshot.count, 1)
    assert.lengthOf(snapshot.users, 1)
    assert.equal(snapshot.users[0].name, 'First')
  })
})
