import { Logger } from '@adonisjs/core/logger'

/** A disabled AdonisJS logger that keeps the arguments of each warn() call for assertions. */
export class RecordingLogger extends Logger {
  readonly warnings: unknown[][] = []

  constructor() {
    super({ enabled: false })
  }

  override warn(...args: unknown[]): void {
    this.warnings.push(args)
  }
}
