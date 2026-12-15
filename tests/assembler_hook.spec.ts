import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import { pathToFileURL } from 'node:url'
import { DevServer } from '@adonisjs/assembler'
import { IndexGenerator } from '@adonisjs/assembler/index_generator'
import { cliui } from '@adonisjs/core/ace'
import { test } from '@japa/runner'
import Hooks from '@poppinss/hooks'
import ts from 'typescript'
import assemblerHook, { generateSocketRegistry } from '../src/assembler_hook.js'

type RegistryHook = ReturnType<typeof generateSocketRegistry>['run']

/** An Assembler dev server for an application directory. It starts nothing until start() is called. */
function makeDevServer(appRoot: string) {
  return new DevServer(pathToFileURL(`${appRoot}/`), { scriptArgs: [], nodeArgs: [] })
}

/** A dev server that reports HMR mode, as under `node ace serve --hmr`, without starting the application. */
class HmrDevServer extends DevServer {
  override get mode(): 'hmr' {
    return 'hmr'
  }
}

/**
 * Runs a socket registry hook with Assembler's own index generator on an
 * application directory, writing the generated files there. Returns the
 * hooks the registry registered, such as fileChanged, and the generator.
 */
async function runRegistry(appRoot: string, run: RegistryHook = assemblerHook) {
  const indexGenerator = new IndexGenerator(appRoot, cliui({ mode: 'raw' }).logger)
  const hooks: Parameters<RegistryHook>[1] = new Hooks()
  run(makeDevServer(appRoot), hooks, indexGenerator)
  await indexGenerator.generate()

  return { hooks, indexGenerator }
}

/** Writes files into a directory, creating their parent directories. */
function writeFiles(root: string, files: Record<string, string>) {
  for (const [name, source] of Object.entries(files)) {
    const filePath = path.join(root, name)
    fs.mkdirSync(path.dirname(filePath), { recursive: true })
    fs.writeFileSync(filePath, source)
  }
}

/** Source of a minimal channel file. */
function channelSource(className: string, pattern: string) {
  return `import { BaseChannel } from '@adonisjs/socket'\nexport default class ${className} extends BaseChannel { static pattern = '${pattern}' }`
}

/** Generates the client registry for channel classes, each made to extend BaseChannel. */
async function generate(files: { name: string; source: string }[]) {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'socket-assembler-'))

  try {
    const channels = files.map((file) => {
      const source = file.source.replace(
        /export default class ([A-Za-z_$][\w$]*)(\s*)\{/,
        `export default class $1 extends BaseChannel$2{`,
      )

      return [`app/channels/${file.name}`, `import { BaseChannel } from '@adonisjs/socket'\n${source}`]
    })

    writeFiles(root, Object.fromEntries(channels))
    await runRegistry(root)

    return fs.readFileSync(path.join(root, '.adonisjs/client/socket.ts'), 'utf8')
  } finally {
    fs.rmSync(root, { recursive: true })
  }
}

test.group('assembler hook', () => {
  test('exports a lazy-loadable Assembler init hook', async ({ assert, cleanup }) => {
    const root = fs.mkdtempSync(path.join(os.tmpdir(), 'socket-assembler-'))
    cleanup(() => fs.rmSync(root, { recursive: true }))
    writeFiles(root, { 'app/channels/chat_channel.ts': channelSource('ChatChannel', 'chat') })

    const { hooks } = await runRegistry(root, assemblerHook)

    assert.isTrue(fs.existsSync(path.join(root, '.adonisjs/client/socket.ts')))
    assert.isTrue(fs.existsSync(path.join(root, '.adonisjs/server/socket_channels.ts')))
    assert.isTrue(hooks.has('fileChanged'))
  })

  test('generates a channel map from decorated handlers', async ({ assert }) => {
    const output = await generate([
      {
        name: 'chat_channel.ts',
        source: `
          import { onMessage as socketMessage } from '@adonisjs/socket/decorators'
          export default class ChatChannel {
            static pattern = 'chat/:roomId'
            @socketMessage('chat:send')
            sendMessage(socket: unknown, payload: { body: string }) {}
          }
        `,
      },
      {
        name: 'alerts_channel.ts',
        source: `
          import { onMessage as socketMessage } from '@adonisjs/socket/decorators'
          export default class AlertsChannel {
            static pattern = 'alerts'
            @socketMessage('alerts:read')
            read(socket: unknown, payload: { id: number }) {}
          }
        `,
      },
      {
        name: 'threads_channel.ts',
        source: `export default class ThreadsChannel { static pattern = 'threads/:threadId?' }`,
      },
      {
        name: 'files_channel.ts',
        source: `export default class FilesChannel { static pattern = 'files/*' }`,
      },
    ])

    assert.include(output, `readonly 'chat/:roomId': {`)
    assert.include(output, `readonly 'roomId': string | number`)
    assert.include(output, `readonly params: undefined`)
    assert.include(output, `readonly 'threadId'?: string | number`)
    assert.include(output, `readonly 'wildcard': string | number`)
    assert.include(output, `readonly 'chat:send': 'sendMessage'`)
    assert.include(output, `readonly 'alerts:read': 'read'`)
    // Channels follow the order in which Assembler lists their files.
    assert.isBelow(output.indexOf('#channels/alerts_channel'), output.indexOf('#channels/chat_channel'))
    assert.include(output, `readonly channel: typeof import('#channels/chat_channel').default`)

    const generatedSource = ts.createSourceFile('socket.ts', output, ts.ScriptTarget.Latest, true) as ts.SourceFile & {
      parseDiagnostics: readonly ts.Diagnostic[]
    }

    assert.lengthOf(generatedSource.parseDiagnostics, 0)
  })

  test('registers customizable application discovery and output conventions', async ({ assert, cleanup }) => {
    const root = fs.mkdtempSync(path.join(os.tmpdir(), 'socket-assembler-'))
    cleanup(() => fs.rmSync(root, { recursive: true }))
    writeFiles(root, {
      'app/realtime/chat.socket.ts': channelSource('ChatChannel', 'chat'),
      'app/realtime/ignored_channel.ts': channelSource('IgnoredChannel', 'ignored'),
    })

    const registry = generateSocketRegistry({
      source: './app/realtime',
      glob: ['**/*.socket.ts'],
      output: '.adonisjs/socket.ts',
      importAlias: '#realtime',
    })

    await runRegistry(root, registry.run)

    const client = fs.readFileSync(path.join(root, '.adonisjs/socket.ts'), 'utf8')
    const server = fs.readFileSync(path.join(root, '.adonisjs/server/socket_channels.ts'), 'utf8')
    assert.include(client, `readonly channel: typeof import('#realtime/chat.socket').default`)
    assert.include(server, `import Channel0 from '#realtime/chat.socket'`)
    assert.notInclude(client + server, 'ignored')
  })

  test('imports generated channels through the #channels alias by default', async ({ assert, cleanup }) => {
    const root = fs.mkdtempSync(path.join(os.tmpdir(), 'socket-assembler-'))
    cleanup(() => fs.rmSync(root, { recursive: true }))
    writeFiles(root, { 'app/channels/chat_channel.ts': channelSource('ChatChannel', 'chat') })

    await runRegistry(root)

    const client = fs.readFileSync(path.join(root, '.adonisjs/client/socket.ts'), 'utf8')
    const server = fs.readFileSync(path.join(root, '.adonisjs/server/socket_channels.ts'), 'utf8')
    assert.include(client, `readonly channel: typeof import('#channels/chat_channel').default`)
    assert.include(server, `import Channel0 from '#channels/chat_channel'`)
    assert.include(server, 'export const socketChannels = [Channel0] as const')
  })

  test('generates a runtime manifest that Node resolves through the app import map', async ({ assert, cleanup }) => {
    const root = fs.mkdtempSync(path.join(os.tmpdir(), 'socket-assembler-app-'))
    cleanup(() => fs.rmSync(root, { recursive: true }))
    writeFiles(root, {
      'package.json': JSON.stringify({
        type: 'module',
        imports: {
          '#controllers/*': './app/controllers/*.js',
          '#generated/*': './.adonisjs/server/*.js',
          '#channels/*': './app/channels/*.js',
        },
      }),
      'app/channels/chat_channel.js': 'export default class ChatChannel {}',
    })

    await runRegistry(root)
    const manifestPath = path.join(root, '.adonisjs/server/socket_channels.ts')
    const { socketChannels } = await import(pathToFileURL(manifestPath).href)

    assert.lengthOf(socketChannels, 1)
    assert.equal(socketChannels[0].name, 'ChatChannel')
  })

  test('regenerates indexes when a channel file changes', async ({ assert, cleanup }) => {
    const root = fs.mkdtempSync(path.join(os.tmpdir(), 'socket-assembler-'))
    cleanup(() => fs.rmSync(root, { recursive: true }))
    writeFiles(root, { 'app/channels/chat_channel.ts': channelSource('ChatChannel', 'chat') })
    const { hooks } = await runRegistry(root)

    writeFiles(root, { 'app/channels/news_channel.ts': channelSource('NewsChannel', 'news') })
    const newsPath = path.join(root, 'app/channels/news_channel.ts')
    const change = { source: 'watcher', hotReloaded: false, fullReload: true } as const
    await hooks.runner('fileChanged').run('app/channels/news_channel.ts', newsPath, change, makeDevServer(root))

    const server = fs.readFileSync(path.join(root, '.adonisjs/server/socket_channels.ts'), 'utf8')
    assert.include(server, `import Channel1 from '#channels/news_channel'`)
  })

  test('reloads the HMR server when a channel file is added', async ({ assert, cleanup }) => {
    const root = fs.mkdtempSync(path.join(os.tmpdir(), 'socket-assembler-'))
    cleanup(() => fs.rmSync(root, { recursive: true }))
    writeFiles(root, { 'app/channels/chat_channel.ts': channelSource('ChatChannel', 'chat') })
    const { hooks } = await runRegistry(root)
    const reloads: string[] = []

    hooks.add('fileChanged', (relativePath, _absolutePath, info) => {
      if (info.fullReload) {
        reloads.push(relativePath)
      }
    })

    writeFiles(root, {
      'app/channels/news_channel.ts': channelSource('NewsChannel', 'news'),
      'app/models/user.ts': 'export default class User {}',
    })

    const hmrServer = new HmrDevServer(pathToFileURL(`${root}/`), { scriptArgs: [], nodeArgs: [] })
    const added = hooks.runner('fileAdded')
    await added.run('app/channels/news_channel.ts', path.join(root, 'app/channels/news_channel.ts'), hmrServer)
    await added.run('app/models/user.ts', path.join(root, 'app/models/user.ts'), hmrServer)
    // Outside HMR, the dev server already restarts for every added file.
    await added.run(
      'app/channels/news_channel.ts',
      path.join(root, 'app/channels/news_channel.ts'),
      makeDevServer(root),
    )

    assert.deepEqual(reloads, ['app/channels/news_channel.ts'])
  })

  test('reloads the HMR server without the removed channel when a channel file is removed', async ({
    assert,
    cleanup,
  }) => {
    const root = fs.mkdtempSync(path.join(os.tmpdir(), 'socket-assembler-'))
    cleanup(() => fs.rmSync(root, { recursive: true }))
    writeFiles(root, {
      'app/channels/chat_channel.ts': channelSource('ChatChannel', 'chat'),
      'app/channels/room_channel.ts': channelSource('RoomChannel', 'room'),
    })
    const { hooks, indexGenerator } = await runRegistry(root)
    const reloads: string[] = []

    hooks.add('fileChanged', (relativePath, _absolutePath, info) => {
      if (info.fullReload) {
        reloads.push(relativePath)
      }
    })

    const roomPath = path.join(root, 'app/channels/room_channel.ts')
    fs.rmSync(roomPath)
    // Assembler drops the file from its indexes before running the fileRemoved hooks.
    await indexGenerator.removeFile(roomPath)
    const hmrServer = new HmrDevServer(pathToFileURL(`${root}/`), { scriptArgs: [], nodeArgs: [] })
    await hooks.runner('fileRemoved').run('app/channels/room_channel.ts', roomPath, hmrServer)

    const server = fs.readFileSync(path.join(root, '.adonisjs/server/socket_channels.ts'), 'utf8')
    assert.deepEqual(reloads, ['app/channels/room_channel.ts'])
    assert.notInclude(server, 'room_channel')
  })

  test('generates a certain registry for the literal root pattern', async ({ assert }) => {
    const output = await generate([
      {
        name: 'root_channel.ts',
        source: `export default class RootChannel { static pattern = '/' }`,
      },
    ])

    assert.include(output, `readonly '/': {`)
  })

  test('semantically compiles handler references for short and optional handlers', async ({ assert }) => {
    const generated = await generate([
      {
        name: 'payloads_channel.ts',
        source: `
          export default class PayloadsChannel {
            static pattern = 'payloads'
            @onMessage('zero')
            zero() {}
            @onMessage('one')
            one(socket: unknown) {}
            @onMessage('two')
            two(socket: unknown, payload: { body: string }) {}
            @onMessage('optional')
            optional(socket: unknown, payload?: { body: string }) {}
          }
        `.replace(
          'export default class PayloadsChannel',
          `import { onMessage } from '@adonisjs/socket/decorators'\nexport default class PayloadsChannel`,
        ),
      },
    ])

    const output = generated.replaceAll(`'#channels/payloads_channel'`, `'./channel.js'`)

    const root = fs.mkdtempSync(path.join(os.tmpdir(), 'socket-generated-types-'))

    try {
      fs.writeFileSync(path.join(root, 'socket.ts'), output)
      fs.writeFileSync(
        path.join(root, 'channel.d.ts'),
        `declare class PayloadsChannel {
          zero(): void
          one(socket: unknown): void
          two(socket: unknown, payload: { body: string }): void
          optional(socket: unknown, payload?: { body: string }): void
        }
        export default PayloadsChannel`,
      )

      const program = ts.createProgram([path.join(root, 'socket.ts')], {
        module: ts.ModuleKind.NodeNext,
        moduleResolution: ts.ModuleResolutionKind.NodeNext,
        noEmit: true,
        strict: true,
        skipLibCheck: true,
        target: ts.ScriptTarget.ESNext,
      })

      const diagnostics = ts.getPreEmitDiagnostics(program)
      assert.deepEqual(
        diagnostics.map((diagnostic) => ts.flattenDiagnosticMessageText(diagnostic.messageText, '\n')),
        [],
      )
    } finally {
      fs.rmSync(root, { recursive: true })
    }
  })

  for (const pattern of ['users/:id.json', 'users/:id?.json', 'users/:id.json?']) {
    test(`omits unsupported Matchit parameter suffix ${pattern}`, async ({ assert }) => {
      const output = await generate([
        {
          name: 'suffix_channel.ts',
          source: `export default class SuffixChannel { static pattern = '${pattern}' }`,
        },
      ])

      assert.include(output, 'is not supported by generated typing')
      assert.notInclude(output, `readonly pattern: '${pattern}'`)
    })
  }

  test('omits channels with an intermediate base class', async ({ assert }) => {
    const output = await generate([
      {
        name: 'inherited_channel.ts',
        source: `
          class SharedChannel extends BaseChannel {}
          export default class InheritedChannel extends SharedChannel {
            static pattern = 'inherited'
          }
        `,
      },
    ])

    assert.include(output, 'generated contracts do not support channel inheritance')
    assert.notInclude(output, `readonly pattern: 'inherited'`)
  })

  test('omits a dynamic pattern with a generated diagnostic', async ({ assert }) => {
    const output = await generate([
      {
        name: 'dynamic_channel.ts',
        source: `export default class DynamicChannel { static pattern = getPattern() }`,
      },
    ])

    assert.include(output, '// [socket] Omitted #channels/dynamic_channel')
    assert.notInclude(output, 'readonly channel:')
  })

  test('omits patterns unsupported by generated matching without restricting runtime routing', async ({ assert }) => {
    const output = await generate([
      {
        name: 'dynamic_channel.ts',
        source: `export default class DynamicChannel { static pattern = 'teams/:team?/rooms' }`,
      },
    ])

    assert.include(output, 'is not supported by generated typing')
    assert.notInclude(output, 'readonly channel:')
  })

  test('rejects a dynamic decorator event', async ({ assert }) => {
    await assert.rejects(
      () =>
        generate([
          {
            name: 'invalid_channel.ts',
            source: `import { onMessage } from '@adonisjs/socket/decorators'
            export default class InvalidChannel {
              static pattern = 'invalid'
              @onMessage(event) send() {}
            }`,
          },
        ]),
      /needs a literal event/,
    )
  })

  test('rejects abstract channels', async ({ assert }) => {
    await assert.rejects(
      () =>
        generate([
          {
            name: 'abstract_channel.ts',
            source: `export default abstract class AbstractChannel extends BaseChannel {
              static pattern = 'abstract'
              abstract send(socket: unknown, payload: unknown): void
            }`,
          },
        ]),
      /must not be abstract/,
    )
  })

  test('rejects {name}')
    .with([
      {
        name: 'decorated handler with a third required parameter',
        source: `@onMessage('send') send(socket: unknown, payload: unknown, required: unknown) {}`,
        error: /must not require parameters after the payload/,
      },
      {
        name: 'decorated handler with tuple rest parameters',
        source: `@onMessage('send') send(...args: [unknown, unknown, unknown]) {}`,
        error: /must not use rest parameters/,
      },
    ])
    .run(async ({ assert }, { source, error }) => {
      await assert.rejects(
        () =>
          generate([
            {
              name: 'invalid_signature_channel.ts',
              source: `import { onMessage } from '@adonisjs/socket/decorators'
                export default class InvalidSignatureChannel {
                  static pattern = 'invalid'
                  ${source}
                }`,
            },
          ]),
        error,
      )
    })

  test('ignores unrelated decorators named onMessage', async ({ assert }) => {
    const output = await generate([
      {
        name: 'unrelated_channel.ts',
        source: `
          import { onMessage } from 'another-package'
          export default class UnrelatedChannel {
            static pattern = 'unrelated'
            @onMessage('not-a-socket-event') send() {}
          }
        `,
      },
    ])

    assert.notInclude(output, 'not-a-socket-event')
  })

  test('rejects static socket decorators', async ({ assert }) => {
    await assert.rejects(
      () =>
        generate([
          {
            name: 'static_channel.ts',
            source: `
              import * as socket from '@adonisjs/socket/decorators'
              export default class StaticChannel {
                static pattern = 'static'
                @socket.onMessage('send') static send() {}
              }
            `,
          },
        ]),
      /static method/,
    )
  })

  test('rejects duplicate channel patterns', async ({ assert }) => {
    await assert.rejects(
      () =>
        generate([
          {
            name: 'first_channel.ts',
            source: `export default class FirstChannel { static pattern = 'duplicate' }`,
          },
          {
            name: 'second_channel.ts',
            source: `export default class SecondChannel { static pattern = 'duplicate' }`,
          },
        ]),
      /pattern 'duplicate' is declared more than once/,
    )
  })

  test('rejects duplicate normalized channel patterns', async ({ assert }) => {
    await assert.rejects(
      () =>
        generate([
          {
            name: 'first_channel.ts',
            source: `export default class FirstChannel { static pattern = '/chat/:id/' }`,
          },
          {
            name: 'second_channel.ts',
            source: `export default class SecondChannel { static pattern = 'chat/:id' }`,
          },
        ]),
      /pattern 'chat\/:id' is declared more than once/,
    )
  })
})
