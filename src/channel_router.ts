import { Container, type ContainerResolver } from '@adonisjs/core/container'
import { RouteTable } from '@boringnode/route-matcher'
import MiddlewareStack from '@poppinss/middleware'
import {
  SocketResponseError,
  type BaseChannel,
  type BaseChannelConstructor,
  type ChannelInstance,
} from './base_channel.js'
import { ChannelPattern, normalizeChannelParams } from './channel_pattern.js'
import type { AuthenticatedSocket, ChannelMatch, Middleware, MiddlewareContext } from './types.js'

interface RegisteredChannel {
  pattern: ChannelPattern
  channel: BaseChannelConstructor
  middleware: MiddlewareStack<Middleware<unknown>>
}

export type ResolverFactory = () => ContainerResolver<never>

export type ChannelFactory = (channel: BaseChannelConstructor) => ChannelInstance | Promise<ChannelInstance>

/** Builds channels without a container, for standalone use and tests. */
const constructChannel: ChannelFactory = (channel) => new channel()

/** Resolves class middleware from an empty container, for standalone use and tests. */
const createStandaloneResolver: ResolverFactory = () => new Container().createResolver()

/**
 * Matches channel names against registered patterns.
 *
 * Pattern: chat/:roomId
 * Channel: chat/general
 *
 * chat / :roomId
 *   |      |
 * chat / general  => { roomId: "general" }
 */
export class ChannelRouter {
  /**
   * Registered channels keyed by their pattern.
   */
  #channels = new Map<string, RegisteredChannel>()
  #routes = new RouteTable<RegisteredChannel>({ precedence: 'specificity' })

  constructor(
    private readonly makeChannel: ChannelFactory = constructChannel,
    private readonly createResolver: ResolverFactory = createStandaloneResolver,
  ) {}

  /**
   * Registers a channel.
   */
  register(channel: BaseChannelConstructor): void {
    const patternValue = channel.pattern

    if (!patternValue) {
      throw new Error(`Channel ${channel.name} must define a static pattern`)
    }

    if (this.#channels.has(patternValue)) {
      throw new Error(`Channel pattern "${patternValue}" is already registered`)
    }

    const pattern = ChannelPattern.from(patternValue)
    const middleware = new MiddlewareStack<Middleware<unknown>>()
    channel.middlewares?.forEach((one) => middleware.add(one))
    middleware.freeze()
    const registered = { pattern, channel, middleware }

    this.#routes.add(pattern.tokens, registered)
    this.#channels.set(pattern.value, registered)
  }

  /**
   * Matches a channel name against registered patterns.
   */
  match(channelName: string): ChannelMatch | null {
    const matched = this.#routes.match(channelName, true)

    if (!matched) {
      return null
    }

    return {
      channel: matched.value.channel,
      pattern: matched.value.pattern.value,
      params: normalizeChannelParams(matched.params),
    }
  }

  /**
   * Authorizes a socket before it joins a channel.
   */
  async authorize<User = unknown>(socket: AuthenticatedSocket<User>, channelName: string) {
    const matched = this.#routes.match(channelName, true)

    if (!matched) {
      return {
        success: false,
        error: 'Channel not found',
      } as const
    }

    const { channel, middleware } = matched.value
    const params = normalizeChannelParams(matched.params)
    const paramValues = Object.values(params)

    const ctx: MiddlewareContext<User> = {
      socket,
      channel: channelName,
      params,
      presenceData: undefined,
      setPresenceData(data) {
        ctx.presenceData = data
      },
    }

    // Run authorization middlewares. Like an HTTP route, the channel is only
    // authorized once the last middleware calls next().
    const resolver = this.createResolver()
    let authorized = false

    try {
      await middleware
        .runner()
        .finalHandler(async () => {
          authorized = true
        })
        .run((one, next) => {
          return typeof one === 'function' ? one(ctx, next) : one.handle(resolver, ctx, next, one.args)
        })
    } catch (error) {
      return {
        success: false,
        error: error instanceof SocketResponseError ? error.message : 'Authorization failed',
        cause: error,
      } as const
    }

    if (!authorized) {
      return { success: false, error: 'Authorization failed' } as const
    }

    const instance = (await this.makeChannel(channel)) as BaseChannel<User>

    return {
      success: true,
      instance,
      params,
      paramValues,
      presenceData: ctx.presenceData ?? null,
    } as const
  }

  /**
   * Lists all registered channels.
   */
  list() {
    return [...this.#channels.values()].map(({ pattern, channel }) => ({
      pattern: pattern.value,
      name: channel.name,
      options: channel.options,
    }))
  }

  /**
   * Number of registered channels.
   */
  get size(): number {
    return this.#channels.size
  }
}
