import { randomUUID } from 'node:crypto'
import { Bus } from '@boringnode/bus'
import { parseDuration, toMilliseconds, type Duration } from './duration.js'
import { PresenceSocketFrame, type SerializablePresenceSocket } from './presence_socket_frame.js'
import { isRecord } from './shared_types.js'
import type { PresenceSocket } from './presence_manager.js'
import type { Serializable, TransportFactory } from '@boringnode/bus/types/core'

export type { SerializablePresenceSocket } from './presence_socket_frame.js'

const DEFAULT_CHANNEL = 'socket::broadcast'
const DEFAULT_PRESENCE_TIMEOUT = 100
export const DEFAULT_RETRY_QUEUE_MAX_SIZE = 1000

interface ChannelEventMessage {
  [key: string]: Serializable
  type: 'channel:event'
  origin: string
  channel: string
  event: string
  data: Serializable
  except: string[]
}

interface BroadcastEventMessage {
  [key: string]: Serializable
  type: 'broadcast:event'
  origin: string
  event: string
  data: Serializable
}

interface PresenceSocketsRequestMessage {
  [key: string]: Serializable
  type: 'presence:sockets:request'
  origin: string
  requestId: string
  channel: string
}

interface PresenceSocketsResponseMessage {
  [key: string]: Serializable
  type: 'presence:sockets:response'
  origin: string
  target: string
  requestId: string
  sockets: SerializablePresenceSocket[]
}

export type SocketBusMessage =
  | ChannelEventMessage
  | BroadcastEventMessage
  | PresenceSocketsRequestMessage
  | PresenceSocketsResponseMessage

export interface SocketTransportConfig {
  driver: TransportFactory
  channel?: string
  /**
   * How long to wait for other instances to answer a presence snapshot request.
   * A presence subscribe waits for two snapshots, so keep twice this value
   * under the client's subscribe timeout (5000 ms by default).
   */
  presenceTimeout?: Duration
  /**
   * In-memory retry policy for transport publications that fail.
   *
   * The queue is enabled and limited to 1000 distinct messages by default.
   * Set maxSize to null only when an unbounded queue is explicitly desired.
   */
  retryQueue?: SocketRetryQueueConfig
}

export interface SocketRetryQueueConfig {
  enabled?: boolean
  removeDuplicates?: boolean
  maxSize?: number | null
  /**
   * Also retries queued publications on this interval. The queue is always
   * retried when the transport reconnects. A zero duration, such as `0` or
   * `'0s'`, disables the interval like false.
   */
  retryInterval?: Duration | false
}

function resolveRetryQueueConfig(config: SocketRetryQueueConfig | undefined) {
  const maxSize = config?.maxSize === undefined ? DEFAULT_RETRY_QUEUE_MAX_SIZE : config.maxSize

  if (maxSize !== null && (!Number.isSafeInteger(maxSize) || maxSize <= 0)) {
    throw new Error('transport.retryQueue.maxSize must be a positive integer or null')
  }

  const interval = config?.retryInterval

  // A zero interval reads as "no periodic retry", so it is an alias of false.
  const retryInterval =
    interval === false || (interval !== undefined && toMilliseconds(interval) === 0)
      ? (false as const)
      : parseDuration('transport.retryQueue.retryInterval', interval)

  return {
    enabled: true,
    ...config,
    maxSize,
    retryInterval,
  }
}

interface SocketBusHandlers {
  channel(message: Extract<SocketBusMessage, { type: 'channel:event' }>): void
  broadcast(message: Extract<SocketBusMessage, { type: 'broadcast:event' }>): void
  presenceSockets(channel: string): SerializablePresenceSocket[]
}

interface PendingPresenceRequest {
  sockets: PresenceSocketFrame[]
  resolve(sockets: PresenceSocket[]): void
  timeout: ReturnType<typeof setTimeout>
}

interface ParsedPresenceSocketsResponseMessage {
  type: 'presence:sockets:response'
  origin: string
  target: string
  requestId: string
  sockets: PresenceSocketFrame[]
}

type ParsedSocketBusMessage =
  | Exclude<SocketBusMessage, PresenceSocketsResponseMessage>
  | ParsedPresenceSocketsResponseMessage

function parseBusMessage(payload: unknown): ParsedSocketBusMessage | null {
  if (!isRecord(payload)) {
    return null
  }

  const message = payload

  if (typeof message.origin !== 'string') {
    return null
  }

  switch (message.type) {
    case 'channel:event': {
      const isChannelEvent =
        typeof message.channel === 'string' &&
        typeof message.event === 'string' &&
        Array.isArray(message.except) &&
        message.except.every((socketId) => typeof socketId === 'string')

      return isChannelEvent ? (message as ChannelEventMessage) : null
    }

    case 'broadcast:event':
      return typeof message.event === 'string' ? (message as BroadcastEventMessage) : null
    case 'presence:sockets:request':
      return typeof message.requestId === 'string' && typeof message.channel === 'string'
        ? (message as PresenceSocketsRequestMessage)
        : null
    case 'presence:sockets:response':
      if (
        typeof message.target !== 'string' ||
        typeof message.requestId !== 'string' ||
        !Array.isArray(message.sockets)
      ) {
        return null
      }

      const sockets = Array.from(message.sockets, PresenceSocketFrame.fromTransport)

      return sockets.every((socket) => socket !== null)
        ? ({ ...message, sockets } as ParsedPresenceSocketsResponseMessage)
        : null
    default:
      return null
  }
}

export class SocketBus {
  #origin = randomUUID()
  #channel: string
  #bus: Bus
  #presenceTimeout: number
  #pendingPresenceRequests = new Map<string, PendingPresenceRequest>()
  #closing = false

  constructor(
    transport: SocketTransportConfig,
    private readonly handlers: SocketBusHandlers,
  ) {
    this.#channel = transport.channel ?? DEFAULT_CHANNEL
    this.#presenceTimeout =
      parseDuration('transport.presenceTimeout', transport.presenceTimeout) ?? DEFAULT_PRESENCE_TIMEOUT
    // Validate before creating the transport: a driver opens its connections
    // as soon as it is created, and nothing would close them after a throw.
    const retryQueue = resolveRetryQueueConfig(transport.retryQueue)
    this.#bus = new Bus(transport.driver(), { retryQueue })
  }

  async start(): Promise<void> {
    await this.#bus.subscribe(this.#channel, (payload) => {
      try {
        const message = parseBusMessage(payload)

        if (!message || message.origin === this.#origin) {
          return
        }

        switch (message.type) {
          case 'channel:event':
            this.handlers.channel(message)

            return
          case 'broadcast:event':
            this.handlers.broadcast(message)

            return
          case 'presence:sockets:request':
            void this.#respondToPresenceRequest(message).catch(() => {})

            return
          case 'presence:sockets:response':
            this.#handlePresenceResponse(message)

            return
        }
      } catch {
        return
      }
    })
  }

  publishChannel(channel: string, event: string, data: unknown, except?: string[]): void {
    if (this.#closing) {
      return
    }

    const message: SocketBusMessage = {
      type: 'channel:event',
      origin: this.#origin,
      channel,
      event,
      data: data as Serializable,
      except: except ?? [],
    }

    void this.#bus.publish(this.#channel, message)
  }

  publishBroadcast(event: string, data: unknown): void {
    if (this.#closing) {
      return
    }

    const message: BroadcastEventMessage = {
      type: 'broadcast:event',
      origin: this.#origin,
      event,
      data: data as Serializable,
    }

    void this.#bus.publish(this.#channel, message)
  }

  fetchPresenceSockets(channel: string): Promise<PresenceSocket[]> {
    if (this.#closing) {
      return Promise.resolve([])
    }

    const requestId = randomUUID()

    return new Promise((resolve) => {
      const timeout = setTimeout(() => {
        const request = this.#pendingPresenceRequests.get(requestId)

        if (!request) {
          return
        }

        this.#pendingPresenceRequests.delete(requestId)
        resolve(request.sockets.map((socket) => socket.toSocket()))
      }, this.#presenceTimeout)

      this.#pendingPresenceRequests.set(requestId, {
        sockets: [],
        resolve,
        timeout,
      })

      const message: PresenceSocketsRequestMessage = {
        type: 'presence:sockets:request',
        origin: this.#origin,
        requestId,
        channel,
      }

      void this.#bus.publish(this.#channel, message)
    })
  }

  /**
   * Publications sent once closing started are dropped, not queued: hooks
   * or application code may still broadcast, and a write racing the
   * transport disconnect would make it fail.
   */
  async close(): Promise<void> {
    this.#closing = true

    for (const [requestId, request] of this.#pendingPresenceRequests) {
      clearTimeout(request.timeout)
      request.resolve(request.sockets.map((socket) => socket.toSocket()))
      this.#pendingPresenceRequests.delete(requestId)
    }

    await this.#bus.disconnect()
  }

  async #respondToPresenceRequest(
    message: Extract<SocketBusMessage, { type: 'presence:sockets:request' }>,
  ): Promise<void> {
    if (this.#closing) {
      return
    }

    const response: PresenceSocketsResponseMessage = {
      type: 'presence:sockets:response',
      origin: this.#origin,
      target: message.origin,
      requestId: message.requestId,
      sockets: this.handlers.presenceSockets(message.channel),
    }

    await this.#bus.publish(this.#channel, response as Serializable)
  }

  #handlePresenceResponse(message: ParsedPresenceSocketsResponseMessage): void {
    if (message.target !== this.#origin) {
      return
    }

    const request = this.#pendingPresenceRequests.get(message.requestId)

    if (!request) {
      return
    }

    request.sockets.push(...message.sockets)
  }
}
