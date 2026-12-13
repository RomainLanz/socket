import type { AuthenticatedSocket } from './types.js'

type DecoratedChannelHandler<User> = (socket: AuthenticatedSocket<User>, data: unknown) => unknown

interface ChannelMessageHandlerDefinition {
  event: string
  methodName: string | symbol
}

const decoratedHandlers = new WeakMap<object, ChannelMessageHandlerDefinition[]>()

/**
 * Method decorator used to bind an incoming channel event to a method.
 */
export function onMessage<EventName extends string>(event: EventName): MethodDecorator {
  return (target, propertyKey, descriptor) => {
    if (typeof descriptor?.value !== 'function') {
      throw new Error(`@onMessage("${event}") can only be used on methods`)
    }

    const constructor = target.constructor
    const handlers = [...(decoratedHandlers.get(constructor) ?? [])]

    handlers.push({ event, methodName: propertyKey })

    decoratedHandlers.set(constructor, handlers)
  }
}

/**
 * Resolve decorated handlers for a channel instance, including inherited ones.
 * Child classes override parent handlers when the event name is the same.
 */
export function getDecoratedChannelHandlers<User = unknown>(
  // oxlint-disable-next-line anti-slop/no-object-parameters -- public API: accepts any decorated instance
  instance: object,
): Record<string, DecoratedChannelHandler<User>> {
  // Event names come from clients: without a prototype, only decorated events resolve.
  const handlers: Record<string, DecoratedChannelHandler<User>> = Object.create(null)

  // Parents first, so a child handler replaces an inherited one for the same event.
  for (const constructor of constructorChain(instance.constructor).reverse()) {
    for (const { event, methodName } of decoratedHandlers.get(constructor) ?? []) {
      // Resolve the method on the instance, so a child that overrides it without redecorating wins.
      // oxlint-disable-next-line anti-slop/no-reflect-get -- the name comes from @onMessage, not from clients
      const method: unknown = Reflect.get(instance, methodName)

      if (typeof method === 'function') {
        handlers[event] = method.bind(instance)
      }
    }
  }

  return handlers
}

/**
 * Lists a class and its parent classes, from the class itself up to the root class.
 */
function constructorChain(start: Function): object[] {
  const chain: object[] = []

  for (
    let constructor: object = start;
    constructor !== Function.prototype;
    constructor = Object.getPrototypeOf(constructor)
  ) {
    chain.push(constructor)
  }

  return chain
}
