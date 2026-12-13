import { moduleImporter } from '@adonisjs/core/container'
import type { ChannelMiddlewareArgs, ChannelMiddlewareAsClass, ParsedChannelMiddleware } from './types.js'

type LazyMiddleware = () => Promise<{ default: ChannelMiddlewareAsClass }>

type MiddlewareOf<Reference extends LazyMiddleware> = Awaited<ReturnType<Reference>>['default']

/** One function per named middleware, taking the arguments its handle method accepts. */
export type NamedChannelMiddleware<Collection extends Record<string, LazyMiddleware>> = {
  [Name in keyof Collection]: (
    ...args: ChannelMiddlewareArgs<MiddlewareOf<Collection[Name]>>
  ) => ParsedChannelMiddleware
}

/**
 * Defines named channel middleware, the same way `router.named` defines HTTP middleware.
 * Each entry becomes a function that channels call in `static middlewares`.
 *
 * @example
 * ```ts
 * export const middleware = defineChannelMiddleware({
 *   roomAccess: () => import('#middleware/socket/room_access_middleware'),
 * })
 *
 * class ChatChannel extends BaseChannel {
 *   static middlewares = [middleware.roomAccess()]
 * }
 * ```
 */
export function defineChannelMiddleware<Collection extends Record<string, LazyMiddleware>>(
  collection: Collection,
): NamedChannelMiddleware<Collection>
export function defineChannelMiddleware(collection: Record<string, LazyMiddleware>) {
  const entries = Object.entries(collection).map(([name, reference]) => {
    const handler = moduleImporter(reference, 'handle').toHandleMethod()
    const middleware = (args?: unknown): ParsedChannelMiddleware => ({ ...handler, name, reference, args })

    return [name, middleware] as const
  })

  return Object.fromEntries(entries)
}
