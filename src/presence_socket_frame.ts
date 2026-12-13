import { PRESENCE_DATA_KEY, type PresenceSocket, type PresenceUser } from './presence_manager.js'
import { isRecord } from './shared_types.js'
import type { Serializable } from '@boringnode/bus/types/core'

interface SerializablePresenceUser {
  [key: string]: Serializable
  id: string
  joinedAt: string
}

export interface SerializablePresenceSocket {
  [key: string]: Serializable
  id: string
  data: {
    [key: string]: Serializable
  }
}

/**
 * Transport representation of one socket participating in distributed presence.
 */
export class PresenceSocketFrame {
  private constructor(
    private readonly transportValue: SerializablePresenceSocket,
    private readonly socketValue: PresenceSocket,
  ) {}

  /**
   * Create one transport frame from a local socket presence entry.
   */
  static fromSocket(channel: string, socket: PresenceSocket): PresenceSocketFrame {
    const user = socket.data[PRESENCE_DATA_KEY]?.[channel]

    if (!user || Number.isNaN(user.joinedAt.getTime())) {
      throw new Error(`Socket "${socket.id}" has no valid presence for channel "${channel}"`)
    }

    const transport: SerializablePresenceSocket = {
      id: socket.id,
      data: {
        [PRESENCE_DATA_KEY]: {
          [channel]: {
            // Keep custom fields. Convert only the presence timestamp.
            ...user,
            joinedAt: user.joinedAt.toISOString(),
          } as SerializablePresenceUser,
        },
      },
    }

    return new PresenceSocketFrame(transport, socket)
  }

  /**
   * Validate one transport value and restore its presence timestamps.
   */
  static fromTransport(value: unknown): PresenceSocketFrame | null {
    if (!isRecord(value)) {
      return null
    }

    // A valid frame needs a socket ID and one object for socket data.
    const { id, data } = value

    if (typeof id !== 'string' || !isRecord(data)) {
      return null
    }

    const presence = data[PRESENCE_DATA_KEY]

    // A socket can have no presence entries.
    if (presence === undefined) {
      return new PresenceSocketFrame(value as SerializablePresenceSocket, {
        id,
        data: { ...data },
      })
    }

    if (!isRecord(presence)) {
      return null
    }

    // Validate all members before this frame becomes a PresenceSocket.
    const restoredPresence: Record<string, PresenceUser> = {}

    for (const [channel, candidate] of Object.entries(presence)) {
      if (!isRecord(candidate)) {
        return null
      }

      const { id: userId, joinedAt } = candidate

      if (typeof userId !== 'string' || typeof joinedAt !== 'string' || Number.isNaN(Date.parse(joinedAt))) {
        return null
      }

      // Keep custom fields. Restore only the presence timestamp.
      restoredPresence[channel] = { ...candidate, id: userId, joinedAt: new Date(joinedAt) }
    }

    return new PresenceSocketFrame(value as SerializablePresenceSocket, {
      id,
      data: {
        ...data,
        [PRESENCE_DATA_KEY]: restoredPresence,
      },
    })
  }

  /**
   * Return the validated transport value.
   */
  toTransport(): SerializablePresenceSocket {
    return this.transportValue
  }

  /**
   * Return the socket value with restored presence timestamps.
   */
  toSocket(): PresenceSocket {
    return this.socketValue
  }
}
