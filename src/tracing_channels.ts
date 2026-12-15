import diagnostics_channel from 'node:diagnostics_channel'
import type {
  SocketBroadcastMessage,
  SocketChannelMessage,
  SocketConnectMessage,
  SocketDisconnectMessage,
  SocketSubscribeMessage,
  SocketTracingMessage,
  SocketUnsubscribeMessage,
} from './types/tracing_channels.js'
import type { TracingChannelSubscribers } from 'node:diagnostics_channel'

type OperationRunner = <Result>(operation: () => Result) => Result

const operationRunners = new WeakMap<SocketTracingMessage, OperationRunner>()

export function setTracingOperationRunner(message: SocketTracingMessage, runner: OperationRunner) {
  operationRunners.set(message, runner)
}

/**
 * A socket tracing channel. Traced operations run inside the runner registered for their message,
 * so OpenTelemetry can make the operation's span active while it runs.
 */
export interface SocketTracingChannel<Context extends SocketTracingMessage> {
  subscribe(handlers: TracingChannelSubscribers<Context>): void
  unsubscribe(handlers: TracingChannelSubscribers<Context>): void
  traceSync<Result>(operation: () => Result, message: Context): Result
  tracePromise<Result>(operation: () => Promise<Result>, message: Context): Promise<Result>
}

function runOperation<Result>(operation: () => Result, message: SocketTracingMessage): Result {
  const runner = operationRunners.get(message)

  return runner ? runner(operation) : operation()
}

function createTracingChannel<Context extends SocketTracingMessage>(name: string): SocketTracingChannel<Context> {
  const channel = diagnostics_channel.tracingChannel<Context, Context>(name)

  return {
    subscribe: (handlers) => channel.subscribe(handlers),
    unsubscribe: (handlers) => channel.unsubscribe(handlers),
    traceSync(operation, message) {
      try {
        return channel.traceSync(() => runOperation(operation, message), message)
      } finally {
        operationRunners.delete(message)
      }
    },
    async tracePromise(operation, message) {
      try {
        return await channel.tracePromise(() => runOperation(operation, message), message)
      } finally {
        operationRunners.delete(message)
      }
    },
  }
}

export const connectChannel = createTracingChannel<SocketConnectMessage>('adonisjs.socket.connect')

export const disconnectChannel = createTracingChannel<SocketDisconnectMessage>('adonisjs.socket.disconnect')

export const subscribeChannel = createTracingChannel<SocketSubscribeMessage>('adonisjs.socket.subscribe')

export const unsubscribeChannel = createTracingChannel<SocketUnsubscribeMessage>('adonisjs.socket.unsubscribe')

export const channelMessageChannel = createTracingChannel<SocketChannelMessage>('adonisjs.socket.message')

export const broadcastChannel = createTracingChannel<SocketBroadcastMessage>('adonisjs.socket.broadcast')
