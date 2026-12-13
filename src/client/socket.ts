import { BindableChannelPattern, type ChannelParameterValues } from '../bindable_channel_pattern.js'
import { callClientHandler } from './callback.js'
import { Channel } from './channel.js'
import { ClientSocketSession } from './socket_session.js'
import type { ChannelAck, ClientProtocolMessage, ClientRequestMessage } from '../shared_types.js'
import type {
  SocketOptions,
  ConnectionState,
  EventHandler,
  SocketClientTransport,
  ChannelContractFor,
  ChannelContract,
  ChannelCallArgs,
} from './types.js'

export const resolveChannel = Symbol('resolveChannel')

/**
 * Main Socket client.
 */
type IsUntypedRegistry<Registry> = unknown extends Registry ? true : [Registry] extends [undefined] ? true : false

type SocketChannelArgs<Registry> = IsUntypedRegistry<Registry> extends true ? [name: string] : ChannelCallArgs<Registry>

type ChannelResult<Registry, Pattern extends string> =
  IsUntypedRegistry<Registry> extends true ? Channel<ChannelContract> : Channel<ChannelContractFor<Registry, Pattern>>

/** Constructs a concrete channel name from a supported generated pattern. @internal */
export function buildChannelName(pattern: string, parameters: ChannelParameterValues = {}): string {
  const bindablePattern = BindableChannelPattern.parse(pattern)

  if (!bindablePattern) {
    throw new Error(`Unsupported generated channel pattern: ${pattern}`)
  }

  return bindablePattern.bind(parameters)
}

export class Socket<Registry = undefined> implements SocketClientTransport {
  #channels = new Map<string, Channel<unknown>>()
  #url: string
  #path: string
  #session: ClientSocketSession
  #onResubscribeError: SocketOptions['onResubscribeError']

  constructor(options: SocketOptions = {}) {
    const browserWindow = globalThis as typeof globalThis & {
      window?: { location?: { origin?: string } }
    }

    const browserOrigin =
      typeof globalThis === 'object' && browserWindow.window?.location?.origin
        ? browserWindow.window.location.origin
        : ''

    this.#url = options.url ?? browserOrigin
    this.#path = options.path ?? '/socket'
    this.#onResubscribeError = options.onResubscribeError
    this.#session = new ClientSocketSession({
      buildUrl: () => this.#buildUrl(),
      autoReconnect: options.autoReconnect,
      reconnectDelay: options.reconnectDelay,
      reconnectMaxDelay: options.reconnectMaxDelay,
      shouldReconnect: options.shouldReconnect,
      onConnected: () => {
        void this.#resubscribeChannels()
      },
    })
  }

  get state(): ConnectionState {
    return this.#session.state
  }

  get connected(): boolean {
    return this.#session.connected
  }

  connect(): Promise<void> {
    return this.#session.connect()
  }

  /**
   * Closes the connection and drops every direct subscription intent.
   * A channel held by a framework lease stays cached with its callbacks and
   * resubscribes on the next connection. Other channels are unsubscribed and
   * evicted: a later channel() call returns a fresh instance, and the
   * evicted instance can no longer subscribe.
   */
  disconnect(): void {
    for (const [name, channel] of this.#channels) {
      if (channel.$managed) {
        channel.$dropDirectIntent()
        continue
      }

      channel.unsubscribe().catch(() => {})
      channel.$evict()
      this.#channels.delete(name)
    }

    this.#session.disconnect()
  }

  channel<const Args extends SocketChannelArgs<Registry>>(...args: Args): ChannelResult<Registry, Args[0]> {
    const [pattern, parameters] = args as [string, ChannelParameterValues?]
    const name = args.length > 1 ? buildChannelName(pattern, parameters) : pattern

    return this[resolveChannel](name) as ChannelResult<Registry, Args[0]>
  }

  /** Resolves a channel for framework adapters after their public type checks. @internal */
  [resolveChannel](name: string): Channel<unknown> {
    let channel = this.#channels.get(name)

    if (!channel) {
      channel = new Channel(name, this.#session)
      this.#channels.set(name, channel)
    }

    return channel
  }

  async leave(name: string): Promise<void> {
    const channel = this.#channels.get(name)

    if (channel) {
      await channel.unsubscribe()

      if (this.#channels.get(name) === channel && !channel.subscribed) {
        this.#channels.delete(name)
      }
    }
  }

  onStateChange(handler: EventHandler<ConnectionState>): () => void {
    return this.#session.onStateChange(handler)
  }

  on<T = unknown>(event: string, handler: EventHandler<T>): () => void {
    return this.#session.on(event, handler)
  }

  off<T = unknown>(event: string, handler: EventHandler<T>): void {
    this.#session.off(event, handler)
  }

  send(message: ClientProtocolMessage): void {
    this.#session.send(message)
  }

  sendRequest(message: ClientRequestMessage, timeout = 5000): Promise<ChannelAck> {
    return this.#session.sendRequest(message, timeout)
  }

  #buildUrl(): string {
    const browserGlobal = globalThis as typeof globalThis & {
      location?: { origin?: string }
    }

    const url = new URL(this.#url || browserGlobal.location?.origin || 'http://localhost')

    if (url.protocol === 'http:') {
      url.protocol = 'ws:'
    } else if (url.protocol === 'https:') {
      url.protocol = 'wss:'
    } else if (url.protocol !== 'ws:' && url.protocol !== 'wss:') {
      throw new Error(`Unsupported socket URL protocol: ${url.protocol}`)
    }

    url.pathname = this.#path
    url.hash = ''

    return url.toString()
  }

  async #resubscribeChannels(): Promise<void> {
    for (const channel of this.#channels.values()) {
      if (channel.subscribed && !channel.active) {
        await channel.$resubscribe().catch((error) => {
          if (this.#onResubscribeError) {
            callClientHandler(this.#onResubscribeError, {
              channel: channel.name,
              error: error instanceof Error ? error : new Error('Resubscribe failed'),
            })
          }
        })
      }
    }
  }
}
