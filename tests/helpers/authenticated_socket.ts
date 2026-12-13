import { SocketResponseError } from '../../src/base_channel.js'
import type { AuthenticatedSocket } from '../../src/types.js'
import type { WebSocket } from 'ws'

/** The user that test channels read from their sockets. */
export interface TestUser {
  id: string
  fullName: string
}

/**
 * Returns an authenticated socket that is not connected: emit() does nothing,
 * and reading its raw connection fails the test.
 */
export function makeAuthenticatedSocket(
  id = 'socket-1',
  user: TestUser = { id: 'user-1', fullName: 'Ada' },
): AuthenticatedSocket<TestUser> {
  return {
    id,
    user,
    getUserOrFail() {
      if (this.user === undefined) {
        throw new SocketResponseError('Unauthorized')
      }

      return this.user
    },
    emit() {},
    disconnect() {},
    raw: {
      id,
      data: {},
      get connection(): WebSocket {
        throw new Error(`Socket ${id} has no connection in this test`)
      },
    },
  }
}
