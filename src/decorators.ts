import type { ChannelInstance } from './base_channel.js'
import type { AuthenticatedSocket } from './types.js'

type DecoratedChannelHandler<User> = (socket: AuthenticatedSocket<User>, data: unknown) => unknown

interface ChannelMessageHandlerDefinition {
  event: string
  /**
   * Reads the handler from an instance of the decorated class, so a child that
   * overrides the method without redecorating it wins. Declared as a method:
   * handlers are stored per class and only read from instances of that class.
   */
  read(instance: ChannelInstance): unknown
}

const decoratedHandlers = new WeakMap<object, ChannelMessageHandlerDefinition[]>()

/**
 * Method decorator used to bind an incoming channel event to a method.
 */
export function onMessage<EventName extends string>(event: EventName) {
  return <Target extends ChannelInstance, Key extends keyof Target>(
    target: Target,
    propertyKey: Key,
    descriptor: TypedPropertyDescriptor<Target[Key]>,
  ): void => {
    if (typeof descriptor.value !== 'function') {
      throw new Error(`@onMessage("${event}") can only be used on methods`)
    }

    const constructor = target.constructor
    const handlers = [...(decoratedHandlers.get(constructor) ?? [])]

    handlers.push({ event, read: (instance: Target) => instance[propertyKey] })

    decoratedHandlers.set(constructor, handlers)
  }
}

/**
 * Resolve decorated handlers for a channel instance, including inherited ones.
 * Child classes override parent handlers when the event name is the same.
 */
export function getDecoratedChannelHandlers<User = unknown>(
  instance: ChannelInstance,
): Record<string, DecoratedChannelHandler<User>> {
  // Event names come from clients: without a prototype, only decorated events resolve.
  const handlers: Record<string, DecoratedChannelHandler<User>> = Object.create(null)

  // Parents first, so a child handler replaces an inherited one for the same event.
  for (const constructor of constructorChain(instance.constructor).reverse()) {
    for (const { event, read } of decoratedHandlers.get(constructor) ?? []) {
      const method = read(instance)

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
