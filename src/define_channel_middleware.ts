import { moduleImporter } from '@adonisjs/core/container'
import type { ChannelMiddlewareArgs, ChannelMiddlewareAsClass, ParsedChannelMiddleware } from './types.js'

type LazyMiddleware = () => Promise<{ default: ChannelMiddlewareAsClass }>

type MiddlewareOf<Reference extends LazyMiddleware> = Awaited<ReturnType<Reference>>['default']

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
): {
  [Name in keyof Collection]: (
    ...args: ChannelMiddlewareArgs<MiddlewareOf<Collection[Name]>>
  ) => ParsedChannelMiddleware
} {
  const named: Record<string, (args?: unknown) => ParsedChannelMiddleware> = {}

  for (const [name, reference] of Object.entries(collection)) {
    const handler = moduleImporter(reference, 'handle').toHandleMethod()

    named[name] = (args) => ({ ...handler, name, reference, args })
  }

  return named as ReturnType<typeof defineChannelMiddleware<Collection>>
}
