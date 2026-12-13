import { test } from '@japa/runner'
import { BaseChannel } from '../src/base_channel.js'
import { ChannelPattern } from '../src/channel_pattern.js'
import { ChannelRouter } from '../src/channel_router.js'
import { defineChannelMiddleware } from '../src/define_channel_middleware.js'
import { makeAuthenticatedSocket } from './helpers/authenticated_socket.js'

test.group('channel router', () => {
  test('channel patterns match channel names and extract params', ({ assert }) => {
    const pattern = ChannelPattern.from('chat/:roomId/messages/:messageId')

    assert.deepEqual(pattern.match('chat/general/messages/42'), {
      roomId: 'general',
      messageId: '42',
    })
  })

  test('channel patterns reject names with different static segments', ({ assert }) => {
    const pattern = ChannelPattern.from('chat/:roomId')

    assert.isNull(pattern.match('presence/general'))
  })

  test('channel patterns reject names with different segment counts', ({ assert }) => {
    const pattern = ChannelPattern.from('chat/:roomId')

    assert.isNull(pattern.match('chat/general/thread'))
  })

  test('runtime routing keeps patterns outside the generated subset', ({ assert }) => {
    const pattern = ChannelPattern.from('users/:id.json')

    assert.deepEqual(pattern.match('users/42.json'), { id: '42' })
  })

  test('preserves optional, wildcard, root, and decoding semantics', ({ assert }) => {
    assert.deepEqual(ChannelPattern.from('threads/:threadId?').match('threads'), {})
    assert.deepEqual(ChannelPattern.from('files/*').match('files/images/ada%20lovelace.png'), {
      '*': 'images/ada lovelace.png',
    })
    assert.deepEqual(ChannelPattern.from('*').match('/'), {})
  })

  test('router returns the most specific matching channel', ({ assert }) => {
    class GeneralChannel extends BaseChannel {
      static pattern = 'chat/general'
    }

    class RoomChannel extends BaseChannel {
      static pattern = 'chat/:roomId'
    }

    const router = new ChannelRouter()
    router.register(RoomChannel)
    router.register(GeneralChannel)

    const matched = router.match('chat/general')

    assert.equal(matched?.channel, GeneralChannel)
    assert.equal(matched?.pattern, 'chat/general')
    assert.deepEqual(matched?.params, {})
  })

  test('router keeps decoded wildcard params slash-separated', ({ assert }) => {
    class FilesChannel extends BaseChannel {
      static pattern = 'files/*'
    }

    const router = new ChannelRouter()
    router.register(FilesChannel)

    assert.deepEqual(router.match('files/images/ada%20lovelace.png')?.params, {
      '*': 'images/ada lovelace.png',
    })
  })

  test('router preserves registration order for equally specific channels', ({ assert }) => {
    class FirstChannel extends BaseChannel {
      static pattern = 'chat/:roomId'
    }

    class SecondChannel extends BaseChannel {
      static pattern = 'chat/:id'
    }

    const router = new ChannelRouter()
    router.register(FirstChannel)
    router.register(SecondChannel)

    const matched = router.match('chat/general')

    assert.equal(matched?.channel, FirstChannel)
    assert.equal(matched?.pattern, 'chat/:roomId')
    assert.deepEqual(matched?.params, { roomId: 'general' })
  })

  test('resolves channel instances through the configured factory', async ({ assert }) => {
    const dependency = { name: 'injected' }

    class InjectedChannel extends BaseChannel {
      static pattern = 'injected'

      constructor(readonly injectedDependency: typeof dependency) {
        super()
      }
    }

    const router = new ChannelRouter((Channel) => new Channel(dependency))
    router.register(InjectedChannel)

    const result = await router.authorize(makeAuthenticatedSocket(), 'injected')

    if (!result.success || !(result.instance instanceof InjectedChannel)) {
      throw new Error('Expected the router to build an InjectedChannel')
    }

    assert.strictEqual(result.instance.injectedDependency, dependency)
  })

  test('allows each middleware to advance the chain only once', async ({ assert }) => {
    const calls: string[] = []

    class GuardedChannel extends BaseChannel {
      static pattern = 'guarded'
      static middlewares = [
        async (_ctx: unknown, next: () => Promise<void>) => {
          calls.push('first')
          await next()
          await next()
        },
        async () => {
          calls.push('second')
        },
        async (_ctx: unknown, next: () => Promise<void>) => {
          calls.push('third')
          await next()
        },
      ]
    }

    const router = new ChannelRouter()
    router.register(GuardedChannel)

    const result = await router.authorize(makeAuthenticatedSocket(), 'guarded')

    assert.isFalse(result.success)
    assert.deepEqual(calls, ['first', 'second'])
  })

  test('denies the channel without building it when a middleware does not call next', async ({ assert }) => {
    let constructed = 0

    class SilentChannel extends BaseChannel {
      static pattern = 'silent'
      static middlewares = [async () => {}]

      constructor() {
        super()
        constructed++
      }
    }

    const router = new ChannelRouter()
    router.register(SilentChannel)

    const result = await router.authorize(makeAuthenticatedSocket(), 'silent')

    assert.isFalse(result.success)
    assert.equal(constructed, 0)
  })

  test('runs named middleware with its arguments', async ({ assert }) => {
    const calls: unknown[] = []

    class RoleMiddleware {
      handle = async (_ctx: unknown, next: () => Promise<void>, options: { role: string }) => {
        calls.push(options.role)
        await next()
      }
    }

    const middleware = defineChannelMiddleware({ role: async () => ({ default: RoleMiddleware }) })

    // @ts-expect-error the role middleware requires its options
    middleware.role()

    class RoleChannel extends BaseChannel {
      static pattern = 'role'
      static middlewares = [middleware.role({ role: 'admin' })]
    }

    const router = new ChannelRouter()
    router.register(RoleChannel)

    const result = await router.authorize(makeAuthenticatedSocket(), 'role')

    assert.isTrue(result.success)
    assert.deepEqual(calls, ['admin'])
  })
})
