import { SocketService as InternalSocketService, type SocketServiceBootOptions } from '../../src/socket_service.js'
import { makeHttpContext } from './http_context.js'

/** Internal Node-level tests do not boot Adonis, so use one deliberately minimal context fixture. */
export class SocketService<User = unknown> extends InternalSocketService<User> {
  override boot(options: Omit<SocketServiceBootOptions<User>, 'runWithHttpContext'>): Promise<void> {
    return super.boot({
      ...options,
      async runWithHttpContext(_request, handler, shortCircuitBeforeMiddleware) {
        const httpContext = makeHttpContext()
        const earlyResult = await shortCircuitBeforeMiddleware?.(httpContext)

        return earlyResult === undefined ? handler(httpContext) : earlyResult
      },
    })
  }
}
