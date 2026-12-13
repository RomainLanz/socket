import type { SocketAuthenticationHandler } from './types.js'

/**
 * The part of the AdonisJS authenticator this package uses. The package does not depend on
 * @adonisjs/auth, so the authenticator is checked at runtime instead of imported.
 */
interface AdonisAuthenticator {
  authenticateUsing(): Promise<unknown>
  getUserOrFail(): unknown
}

function isAdonisAuthenticator(value: unknown): value is AdonisAuthenticator {
  if (typeof value !== 'object' || value === null) {
    return false
  }

  const canAuthenticate = 'authenticateUsing' in value && typeof value.authenticateUsing === 'function'

  return canAuthenticate && 'getUserOrFail' in value && typeof value.getUserOrFail === 'function'
}

export function authenticateWithAdonisAuth<User = unknown>(): SocketAuthenticationHandler<User> {
  return async (ctx) => {
    const auth = 'auth' in ctx.httpContext ? ctx.httpContext.auth : undefined

    if (!isAdonisAuthenticator(auth)) {
      throw new Error('AdonisJS Auth must be initialized by websocket middleware before authenticating sockets')
    }

    await auth.authenticateUsing()

    // The configured Adonis authenticator owns the application's User type.
    return auth.getUserOrFail() as User
  }
}
