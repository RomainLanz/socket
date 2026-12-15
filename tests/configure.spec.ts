import { mkdtemp, readFile, rm, stat, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { pathToFileURL } from 'node:url'
import { cliui } from '@adonisjs/core/ace'
import { Codemods } from '@adonisjs/core/ace/codemods'
import { AppFactory } from '@adonisjs/core/factories/app'
import { test } from '@japa/runner'
import { configure } from '../index.js'

test.group('configure', () => {
  test('registers the provider, the assembler hook, and the channels directory', async ({ assert, cleanup }) => {
    const appRoot = await mkdtemp(join(tmpdir(), 'socket-configure-'))
    cleanup(() => rm(appRoot, { recursive: true, force: true }))
    await writeFile(
      join(appRoot, 'adonisrc.ts'),
      "import { defineConfig } from '@adonisjs/core/app'\n\nexport default defineConfig({})\n",
    )
    await writeFile(join(appRoot, 'package.json'), JSON.stringify({ name: 'app', type: 'module' }))
    await writeFile(join(appRoot, 'tsconfig.json'), '{}')
    const app = new AppFactory().create(pathToFileURL(`${appRoot}/`))
    const codemods = new Codemods(app, cliui({ mode: 'raw' }).logger)

    await configure({ createCodemods: async () => codemods })

    const rcFile = await readFile(join(appRoot, 'adonisrc.ts'), 'utf8')
    const packageJsonText = await readFile(join(appRoot, 'package.json'), 'utf8')
    const channelsDirectory = await stat(join(appRoot, 'app/channels'))
    assert.include(rcFile, "file: () => import('@adonisjs/socket/provider'),\n    environment: ['web', 'test'],")
    assert.include(rcFile, "init: [() => import('@adonisjs/socket/assembler_hook')]")
    assert.deepEqual(JSON.parse(packageJsonText).imports, { '#channels/*': './app/channels/*.js' })
    assert.isTrue(channelsDirectory.isDirectory())
  })
})
