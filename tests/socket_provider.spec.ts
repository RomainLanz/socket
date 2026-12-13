import 'reflect-metadata'
import { createServer, type Server as HttpServer } from 'node:http'
import { inject } from '@adonisjs/core'
import { IgnitorFactory } from '@adonisjs/core/factories'
import { HttpContext } from '@adonisjs/core/http'
import { test } from '@japa/runner'
import { WebSocket } from 'ws'
import SocketProvider from '../providers/socket_provider.js'
import { BaseChannel } from '../src/base_channel.js'
import { defineChannelMiddleware } from '../src/define_channel_middleware.js'
import { makeAuthenticatedSocket } from './helpers/authenticated_socket.js'
import type { SocketService } from '../src/socket_service.js'
import type { SocketConfig } from '../src/types.js'
import type { ContainerResolver } from '@adonisjs/core/container'
import type { ApplicationService, ContainerBindings } from '@adonisjs/core/types'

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

async function connectClient(port: number): Promise<WebSocket> {
  const client = new WebSocket(`ws://127.0.0.1:${port}/socket`)

  await new Promise<void>((resolve, reject) => {
    client.once('open', resolve)
    client.once('error', reject)
  })

  return client
}

interface TestAppOptions {
  config?: SocketConfig
  /** Loads the exports of the generated channel manifest. Defaults to one without channels. */
  loadManifest?: () => Promise<unknown>
  /** Providers to register after the core ones, such as SocketProvider. */
  providers?: (() => Promise<{ default: new (app: ApplicationService) => unknown }>)[]
  /** Receives each log line at warn level and above. */
  writeLog?: (line: string) => void
}

/**
 * Boots an AdonisJS application with its core providers and the socket config,
 * serving HTTP through httpServer. Tests start SocketProvider themselves, or list
 * it in `providers`.
 */
async function makeApp(httpServer: HttpServer, options: TestAppOptions = {}) {
  const destination = { write: options.writeLog ?? (() => {}) }

  const ignitor = new IgnitorFactory()
    .withCoreProviders()
    .withCoreConfig()
    .merge({
      rcFileContents: { providers: options.providers ?? [] },
      config: {
        socket: options.config ?? {},
        logger: { default: 'app', loggers: { app: { enabled: true, level: 'warn', destination } } },
      },
    })
    .create(new URL('../', import.meta.url), {
      // The provider must import the manifest by the name the Assembler hook generates.
      importer: async (moduleIdentifier) => {
        if (moduleIdentifier !== '#generated/socket_channels') {
          throw new Error(`Unexpected import ${moduleIdentifier}`)
        }

        return options.loadManifest ? options.loadManifest() : { socketChannels: [] }
      },
    })

  const app = ignitor.createApp('web')
  await app.init()
  await app.boot()
  const server = await app.container.make('server')
  server.setNodeServer(httpServer)

  return app
}

/** Registers, boots, and starts the socket provider of an application. */
async function startSocketProvider(app: ApplicationService) {
  const provider = new SocketProvider(app)
  provider.register()
  await provider.boot()
  await provider.ready()
}

test.group('socket provider', () => {
  test('registers the generated manifest', async ({ assert }) => {
    class GeneratedChannel extends BaseChannel {
      static pattern = 'generated'
    }

    const app = await makeApp(createServer(), { loadManifest: async () => ({ socketChannels: [GeneratedChannel] }) })
    const provider = new SocketProvider(app)
    provider.register()
    await provider.boot()
    const router = await app.container.make('socket.router')
    assert.equal(router.match('generated')?.channel, GeneratedChannel)
  })

  test('resolves generated channel instances through the AdonisJS container', async ({ assert }) => {
    const dependency = { name: 'container dependency' }

    class GeneratedChannel extends BaseChannel {
      static pattern = 'generated'

      constructor(readonly injectedDependency: typeof dependency) {
        super()
      }
    }

    const app = await makeApp(createServer(), { loadManifest: async () => ({ socketChannels: [GeneratedChannel] }) })
    app.container.bind(GeneratedChannel, () => new GeneratedChannel(dependency))

    const provider = new SocketProvider(app)
    provider.register()
    await provider.boot()

    const router = await app.container.make('socket.router')
    const result = await router.authorize(makeAuthenticatedSocket(), 'generated')

    if (!result.success || !(result.instance instanceof GeneratedChannel)) {
      throw new Error('Expected the router to build a GeneratedChannel')
    }

    assert.strictEqual(result.instance.injectedDependency, dependency)
  })

  test('injects channel middleware dependencies through the AdonisJS container', async ({ assert }) => {
    class MiddlewareDependency {
      constructor(readonly resolver: ContainerResolver<ContainerBindings>) {}
    }

    const resolvedDependencies: MiddlewareDependency[] = []

    // Applications emit this metadata through tsconfig.app; the package tsconfig does not.
    @inject()
    @Reflect.metadata('design:paramtypes', [MiddlewareDependency])
    class FirstInjectedMiddleware {
      constructor(readonly dependency: MiddlewareDependency) {}

      async handle(_ctx: unknown, next: () => Promise<void>) {
        resolvedDependencies.push(this.dependency)
        await next()
      }
    }

    @inject()
    @Reflect.metadata('design:paramtypes', [MiddlewareDependency])
    class SecondInjectedMiddleware {
      constructor(readonly dependency: MiddlewareDependency) {}

      async handle(_ctx: unknown, next: () => Promise<void>) {
        resolvedDependencies.push(this.dependency)
        await next()
      }
    }

    const middleware = defineChannelMiddleware({
      first: async () => ({ default: FirstInjectedMiddleware }),
      second: async () => ({ default: SecondInjectedMiddleware }),
    })

    class GeneratedChannel extends BaseChannel {
      static pattern = 'generated'
      static middlewares = [middleware.first(), middleware.second()]
    }

    const app = await makeApp(createServer(), { loadManifest: async () => ({ socketChannels: [GeneratedChannel] }) })
    app.container.bind(MiddlewareDependency, (resolver) => {
      return new MiddlewareDependency(resolver)
    })

    const provider = new SocketProvider(app)
    provider.register()
    await provider.boot()

    const router = await app.container.make('socket.router')
    const result = await router.authorize(makeAuthenticatedSocket(), 'generated')

    if (!result.success) {
      throw result.cause
    }

    assert.isTrue(result.success)
    assert.lengthOf(resolvedDependencies, 2)
    assert.instanceOf(resolvedDependencies[0], MiddlewareDependency)
    assert.strictEqual(resolvedDependencies[0].resolver, resolvedDependencies[1].resolver)
  })

  test('does not mask generated manifest import or export failures', async ({ assert }) => {
    const importFailure = Object.assign(new Error('missing channel dependency'), {
      code: 'ERR_MODULE_NOT_FOUND',
    })

    const failingApp = await makeApp(createServer(), {
      loadManifest: async () => {
        throw importFailure
      },
    })

    const failingProvider = new SocketProvider(failingApp)
    failingProvider.register()
    await assert.rejects(() => failingProvider.boot(), 'Failed to load generated socket channels')

    const malformedApp = await makeApp(createServer(), { loadManifest: async () => ({}) })
    const malformedProvider = new SocketProvider(malformedApp)
    malformedProvider.register()
    await assert.rejects(
      () => malformedProvider.boot(),
      'Generated socket channel manifest must export a socketChannels array',
    )
  })

  test('releases the HTTP context after connecting without auth or middleware', async ({ assert }) => {
    const httpServer = createServer()
    const app = await makeApp(httpServer)
    const server = await app.container.make('server')
    const originalCreate = server.createHttpContext.bind(server)
    let createdContexts = 0
    let createdContext: HttpContext | undefined
    server.createHttpContext = (...args) => {
      createdContexts += 1
      createdContext = originalCreate(...args)

      return createdContext
    }

    await startSocketProvider(app)
    const socket = await app.container.make('socket')
    let connectedRaw: object | undefined
    socket.on('connect', ({ socket: connectedSocket }) => {
      connectedRaw = connectedSocket.raw
    })
    const port = await listen(httpServer)
    const client = await connectClient(port)

    try {
      assert.equal(createdContexts, 1)
      assert.instanceOf(createdContext, HttpContext)
      assert.notProperty(connectedRaw, 'request')
      assert.notProperty(connectedRaw, 'httpContext')
    } finally {
      client.close()
      await socket.close()
      await closeHttpServer(httpServer)
    }
  }).timeout(10_000)

  test('fails boot for generated channels with invalid exports', async ({ assert }) => {
    class NotAChannel {
      static pattern = 'invalid'
    }

    const app = await makeApp(createServer(), { loadManifest: async () => ({ socketChannels: [NotAChannel] }) })
    const provider = new SocketProvider(app)
    provider.register()
    await assert.rejects(
      () => provider.boot(),
      'Socket channel generated channel at index 0 must default export a BaseChannel with a pattern',
    )
  })

  test('runs lazy upgrade middleware before authenticating the socket', async ({ assert }) => {
    const httpServer = createServer()
    const preparedContexts = new WeakSet<HttpContext>()
    let authenticatedContext: HttpContext | undefined
    const order: string[] = []

    class LazyUpgradeMiddleware {
      async handle(ctx: HttpContext, next: () => Promise<void>) {
        order.push('middleware:before')
        preparedContexts.add(ctx)
        await next()
        order.push('middleware:after')
      }
    }

    const config: SocketConfig = {
      websocket: {
        middleware: [async () => ({ default: LazyUpgradeMiddleware })],
        authenticate({ httpContext }) {
          order.push('authenticate')
          authenticatedContext = httpContext

          if (!preparedContexts.has(httpContext)) {
            return false
          }

          return {
            user: { id: 1 },
          }
        },
      },
    }

    const app = await makeApp(httpServer, { config })
    const server = await app.container.make('server')
    const originalCreate = server.createHttpContext.bind(server)
    server.createHttpContext = (...args) => {
      order.push('context')

      return originalCreate(...args)
    }

    await startSocketProvider(app)

    const port = await listen(httpServer)
    const client = await connectClient(port)

    try {
      assert.deepEqual(order, ['context', 'middleware:before', 'authenticate', 'middleware:after'])
      assert.isTrue(authenticatedContext !== undefined && preparedContexts.has(authenticatedContext))
    } finally {
      client.close()
      const socket = await app.container.make('socket')
      await socket.close()
      await closeHttpServer(httpServer)
    }
  }).timeout(10_000)

  test('rejects middleware short-circuits without authenticating', async ({ assert }) => {
    const httpServer = createServer()
    let authenticated = false

    class ShortCircuitMiddleware {
      async handle() {}
    }

    const app = await makeApp(httpServer, {
      config: {
        websocket: {
          middleware: [async () => ({ default: ShortCircuitMiddleware })],
          authenticate() {
            authenticated = true

            return { id: 'user-1' }
          },
        },
      },
    })

    await startSocketProvider(app)
    const socket = await app.container.make('socket')
    const port = await listen(httpServer)
    const client = new WebSocket(`ws://127.0.0.1:${port}/socket`)

    try {
      const statusCode = await new Promise<number | undefined>((resolve, reject) => {
        client.once('unexpected-response', (_request, response) => resolve(response.statusCode))
        client.once('open', () => reject(new Error('WebSocket unexpectedly connected')))
        client.once('error', () => {})
      })

      assert.equal(statusCode, 500)
      assert.isFalse(authenticated)
      assert.equal(socket.connectionsCount, 0)
    } finally {
      client.terminate()
      await socket.close()
      await closeHttpServer(httpServer)
    }
  }).timeout(10_000)

  test('treats middleware unwind failures as internal server errors', async ({ assert }) => {
    const httpServer = createServer()
    let authenticated = false

    class FailingMiddleware {
      async handle(_ctx: HttpContext, next: () => Promise<void>) {
        await next()
        throw new Error('commit failed')
      }
    }

    const app = await makeApp(httpServer, {
      config: {
        websocket: {
          middleware: [async () => ({ default: FailingMiddleware })],
          authenticate() {
            authenticated = true

            return { id: 'user-1' }
          },
        },
      },
    })

    await startSocketProvider(app)
    const socket = await app.container.make('socket')
    const port = await listen(httpServer)
    const client = new WebSocket(`ws://127.0.0.1:${port}/socket`)

    try {
      const statusCode = await new Promise<number | undefined>((resolve, reject) => {
        client.once('unexpected-response', (_request, response) => resolve(response.statusCode))
        client.once('open', () => reject(new Error('WebSocket unexpectedly connected')))
        client.once('error', () => {})
      })

      assert.equal(statusCode, 500)
      assert.isTrue(authenticated)
      assert.equal(socket.connectionsCount, 0)
    } finally {
      client.terminate()
      await socket.close()
      await closeHttpServer(httpServer)
    }
  }).timeout(10_000)

  test('rejects context creation failures as internal server errors', async ({ assert }) => {
    const httpServer = createServer()
    const app = await makeApp(httpServer)
    const server = await app.container.make('server')
    server.createHttpContext = () => {
      throw new Error('context failed')
    }

    await startSocketProvider(app)
    const socket = await app.container.make('socket')
    const port = await listen(httpServer)
    const client = new WebSocket(`ws://127.0.0.1:${port}/socket`)

    try {
      const statusCode = await new Promise<number | undefined>((resolve, reject) => {
        client.once('unexpected-response', (_request, response) => resolve(response.statusCode))
        client.once('open', () => reject(new Error('WebSocket unexpectedly connected')))
        client.once('error', () => {})
      })

      assert.equal(statusCode, 500)
      assert.equal(socket.connectionsCount, 0)
    } finally {
      client.terminate()
      await socket.close()
      await closeHttpServer(httpServer)
    }
  }).timeout(10_000)

  test('rejects upgrade failures even when the logger throws', async ({ assert }) => {
    const httpServer = createServer()

    const app = await makeApp(httpServer, {
      writeLog() {
        throw new Error('logger failed')
      },
    })

    const server = await app.container.make('server')
    server.createHttpContext = () => {
      throw new Error('context failed')
    }

    await startSocketProvider(app)
    const socket = await app.container.make('socket')
    const port = await listen(httpServer)
    const client = new WebSocket(`ws://127.0.0.1:${port}/socket`)

    try {
      const statusCode = await new Promise<number | undefined>((resolve, reject) => {
        client.once('unexpected-response', (_request, response) => resolve(response.statusCode))
        client.once('open', () => reject(new Error('WebSocket unexpectedly connected')))
        client.once('error', () => {})
      })

      assert.equal(statusCode, 500)
      assert.equal(socket.connectionsCount, 0)
    } finally {
      client.terminate()
      await socket.close()
      await closeHttpServer(httpServer)
    }
  }).timeout(10_000)

  test('closes connected clients before the HTTP server during app termination', async ({ assert }) => {
    const requestStarted = Promise.withResolvers<void>()
    const finishRequest = Promise.withResolvers<void>()

    const httpServer = createServer((_request, response) => {
      requestStarted.resolve()
      void finishRequest.promise.then(() => response.end('finished'))
    })

    let providerShutdownCalled = false
    let remainingHookCalled = false

    class ShutdownProbeProvider {
      async shutdown() {
        providerShutdownCalled = true
      }
    }

    const app = await makeApp(httpServer, {
      providers: [async () => ({ default: ShutdownProbeProvider }), async () => ({ default: SocketProvider })],
    })

    app.terminating(() => {
      remainingHookCalled = true
    })

    let port = 0
    await app.start(async () => {
      port = await listen(httpServer)
      app.terminating(() => closeHttpServer(httpServer))
    })

    const socket = await app.container.make('socket')
    const client = await connectClient(port)
    const clientClosed = Promise.withResolvers<number>()
    client.once('close', (code) => clientClosed.resolve(code))
    const httpRequest = fetch(`http://127.0.0.1:${port}/in-flight`)
    await requestStarted.promise
    const termination = app.terminate()

    let timeout: ReturnType<typeof setTimeout> | undefined

    try {
      const closeCode = await Promise.race([
        clientClosed.promise,
        new Promise<null>((resolve) => {
          timeout = setTimeout(() => resolve(null), 500)
        }),
      ])

      if (timeout) {
        clearTimeout(timeout)
      }

      assert.equal(closeCode, 1001, 'app termination should close WebSockets before draining HTTP')
      assert.isFalse(remainingHookCalled)
      assert.isFalse(providerShutdownCalled)

      finishRequest.resolve()
      const response = await httpRequest
      const body = await response.text()
      assert.equal(body, 'finished')

      const terminatedInTime = await Promise.race([
        termination.then(() => true),
        new Promise<boolean>((resolve) => {
          timeout = setTimeout(() => resolve(false), 500)
        }),
      ])

      if (timeout) {
        clearTimeout(timeout)
      }

      assert.isTrue(terminatedInTime, 'app.terminate() should finish after the HTTP request drains')
      assert.isTrue(remainingHookCalled)
      assert.isTrue(providerShutdownCalled)
    } finally {
      finishRequest.resolve()
      client.terminate()
      await httpRequest.catch(() => {})
      await socket.close()
      await closeHttpServer(httpServer)
      await termination.catch(() => {})
    }
  }).timeout(10_000)

  test('continues app termination when WebSocket closing and warning logs fail', async ({ assert }) => {
    const httpServer = createServer()
    let httpCloseHookCalled = false
    let remainingHookCalled = false
    let providerShutdownCalled = false
    let closeWebSocketsCalled = false

    class ShutdownProbeProvider {
      async shutdown() {
        providerShutdownCalled = true
      }
    }

    const app = await makeApp(httpServer, {
      providers: [async () => ({ default: ShutdownProbeProvider }), async () => ({ default: SocketProvider })],
      writeLog() {
        throw new Error('Unable to log WebSocket shutdown warning')
      },
    })

    app.terminating(() => {
      remainingHookCalled = true
    })

    let socket: SocketService | undefined
    let termination: Promise<void> | undefined

    try {
      await app.start(async () => {
        await listen(httpServer)
        app.terminating(async () => {
          httpCloseHookCalled = true
          await closeHttpServer(httpServer)
        })
      })

      socket = await app.container.make('socket')
      socket.closeWebSockets = async () => {
        closeWebSocketsCalled = true
        throw new Error('Unable to close WebSocket clients')
      }

      termination = app.terminate()
      await termination

      assert.isTrue(closeWebSocketsCalled)
      assert.isTrue(httpCloseHookCalled)
      assert.isTrue(remainingHookCalled)
      assert.isTrue(providerShutdownCalled)
    } finally {
      if (socket) {
        await socket.close().catch(() => {})
      }

      await closeHttpServer(httpServer).catch(() => {})
      await termination?.catch(() => {})
    }
  }).timeout(10_000)
})
