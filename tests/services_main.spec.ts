import { Writable } from 'node:stream'
import { IgnitorFactory } from '@adonisjs/core/factories'
import { setApp } from '@adonisjs/core/services/app'
import { test } from '@japa/runner'

test.group('services/main', () => {
  test('resolves the socket service when the app runs tests', async ({ assert, cleanup }) => {
    const warnings: string[] = []

    const destination = new Writable({
      write(line: Buffer, _encoding, callback) {
        warnings.push(line.toString())
        callback()
      },
    })

    const ignitor = new IgnitorFactory()
      .withCoreProviders()
      .withCoreConfig()
      .merge({
        // The environments configure() registers the provider for.
        rcFileContents: {
          providers: [{ file: () => import('../providers/socket_provider.js'), environment: ['web', 'test'] }],
        },
        config: {
          socket: {},
          logger: { default: 'app', loggers: { app: { enabled: true, level: 'warn', destination } } },
        },
      })
      .create(new URL('../', import.meta.url), { importer: async () => ({ socketChannels: [] }) })

    const app = ignitor.createApp('test')
    await app.init()
    await app.boot()
    await app.start(async () => {})
    cleanup(() => app.terminate())
    setApp(app)

    const { default: socket } = await import('../services/socket.js')

    socket.broadcast('maintenance', { active: true })
    const fake = socket.fake()
    socket.to('chat/general').emit('chat:message', { text: 'Hello' })
    socket.restore()

    fake.assertEmittedTo('chat/general', 'chat:message', { data: { text: 'Hello' } })
    fake.assertNotBroadcasted('maintenance')
    assert.lengthOf(warnings, 1)
    assert.include(warnings[0], 'HTTP server not available; socket server was not started')
  })
})
