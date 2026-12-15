import type ConfigureCommand from '@adonisjs/core/commands/configure'

/** Configures the Socket provider and Assembler hook in an AdonisJS application. */
export async function configure(command: Pick<ConfigureCommand, 'createCodemods'>): Promise<void> {
  const codemods = await command.createCodemods()

  await codemods.updateRcFile((rcFile) => {
    rcFile.addProvider('@adonisjs/socket/provider', ['web', 'test'])
    rcFile.addAssemblerHook('init', '@adonisjs/socket/assembler_hook')
  })

  await codemods.addImportAlias('#channels/*', './app/channels/*.js')
  await codemods.createDirectory('app/channels')
}
