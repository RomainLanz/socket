import {
  SERVER_DISCONNECT_CODE,
  isRecord,
  type ChannelAck,
  type ClientProtocolMessage,
  type ClientRequestMessage,
  type ServerProtocolMessage,
} from '../shared_types.js'
import { callClientHandler } from './callback.js'
import type { ConnectionState, EventHandler } from './types.js'

/** Close code browsers report when a connection fails without a close frame. */
const ABNORMAL_CLOSURE_CODE = 1006

/** React Native has no global CloseEvent, so fall back to an object with the same fields. */
function abnormalClosureEvent(): CloseEvent {
  const init = { code: ABNORMAL_CLOSURE_CODE, reason: '', wasClean: false }

  if (typeof CloseEvent === 'function') {
    return new CloseEvent('close', init)
  }

  return { type: 'close', ...init } as CloseEvent
}

type IncomingMessage = Extract<ServerProtocolMessage, { type: 'ack' | 'event' }>

interface PendingRequest {
  resolve: (value: unknown) => void
  reject: (error: Error) => void
  timer: ReturnType<typeof setTimeout>
}

interface ConnectDeferred extends PromiseWithResolvers<void> {}

/** The part of a browser WebSocket the session uses. */
type SessionWebSocket = Pick<WebSocket, 'readyState' | 'send' | 'close' | 'addEventListener' | 'removeEventListener'>

interface SocketConnection {
  socket: SessionWebSocket
}

type ClientSocketLifecycle =
  | { kind: 'disconnected'; reconnectAttempt: number }
  | { kind: 'waiting'; timer: ReturnType<typeof setTimeout>; reconnectAttempt: number }
  | { kind: 'opening'; deferred: ConnectDeferred; reconnectAttempt: number }
  | {
      kind: 'connecting'
      connection: SocketConnection
      deferred: ConnectDeferred
      reconnectAttempt: number
    }
  | {
      kind: 'opened'
      connection: SocketConnection
      deferred: ConnectDeferred
      reconnectAttempt: number
    }
  | { kind: 'connected'; connection: SocketConnection }
  | { kind: 'failed'; connection: SocketConnection; reconnectAttempt: number }

type DisconnectedLifecycle = Extract<ClientSocketLifecycle, { kind: 'disconnected' }>

type WaitingLifecycle = Extract<ClientSocketLifecycle, { kind: 'waiting' }>

interface ClientSocketSessionOptions {
  buildUrl: () => string
  createWebSocket?: (url: string) => SessionWebSocket
  autoReconnect?: boolean
  reconnectDelay?: number
  reconnectMaxDelay?: number
  random?: () => number
  shouldReconnect?: (event: CloseEvent) => boolean
  onConnected?: () => void
}

export class ClientSocketSession {
  #lifecycle: ClientSocketLifecycle = { kind: 'disconnected', reconnectAttempt: 0 }
  #stateHandlers = new Set<EventHandler<ConnectionState>>()
  #eventHandlers = new Map<string, Set<EventHandler<never>>>()
  // Channel frames and lifecycle events for channels, kept apart so a global
  // server event can never reach a channel under an internal name.
  #internalHandlers = new Map<string, Set<EventHandler<never>>>()
  #pendingRequests = new Map<string, PendingRequest>()
  #requestId = 0
  #buildUrl: () => string
  #createWebSocket: (url: string) => SessionWebSocket
  #autoReconnect: boolean
  #reconnectDelay: number
  #reconnectMaxDelay: number
  #random: () => number
  #shouldReconnect: (event: CloseEvent) => boolean
  #onConnected?: () => void

  constructor(options: ClientSocketSessionOptions) {
    this.#buildUrl = options.buildUrl
    this.#createWebSocket = options.createWebSocket ?? ((url) => new WebSocket(url))
    this.#autoReconnect = options.autoReconnect ?? true
    this.#reconnectDelay = Math.max(0, options.reconnectDelay ?? 250)
    this.#reconnectMaxDelay = Math.max(this.#reconnectDelay, options.reconnectMaxDelay ?? 5000)
    this.#random = options.random ?? Math.random
    this.#shouldReconnect = options.shouldReconnect ?? ((event) => event.code !== SERVER_DISCONNECT_CODE)
    this.#onConnected = options.onConnected
  }

  get state(): ConnectionState {
    switch (this.#lifecycle.kind) {
      case 'opening':
      case 'connecting':
        return 'connecting'
      case 'opened':
      case 'connected':
        return 'connected'
      case 'disconnected':
      case 'waiting':
      case 'failed':
        return 'disconnected'
    }
  }

  get connected(): boolean {
    return this.state === 'connected'
  }

  connect(): Promise<void> {
    if (this.#lifecycle.kind === 'connected') {
      return Promise.resolve()
    }

    if (this.#lifecycle.kind === 'opening' || this.#lifecycle.kind === 'connecting') {
      return this.#lifecycle.deferred.promise
    }

    if (this.#lifecycle.kind === 'opened') {
      return this.#lifecycle.deferred.promise
    }

    const reconnectAttempt = this.#reconnectAttempt
    const failedSocket = this.#lifecycle.kind === 'failed' ? this.#lifecycle.connection.socket : null

    if (this.#lifecycle.kind === 'waiting') {
      clearTimeout(this.#lifecycle.timer)
    }

    const connection = this.#startConnection(reconnectAttempt)
    failedSocket?.close()

    return connection
  }

  #startConnection(reconnectAttempt: number, automatic = false): Promise<void> {
    const deferred = Promise.withResolvers<void>()
    const opening: ClientSocketLifecycle = { kind: 'opening', deferred, reconnectAttempt }
    this.#setLifecycle(opening)

    if (this.#lifecycle !== opening) {
      return deferred.promise
    }

    let socket: SessionWebSocket

    try {
      socket = this.#createWebSocket(this.#buildUrl())
    } catch (error) {
      const disconnected: DisconnectedLifecycle = { kind: 'disconnected', reconnectAttempt }
      this.#setLifecycle(disconnected)
      deferred.reject(error)

      if (automatic) {
        this.#retryAfterAbnormalClosure(disconnected)
      }

      return deferred.promise
    }

    const connection = { socket }

    const connecting: ClientSocketLifecycle = {
      kind: 'connecting',
      connection,
      deferred,
      reconnectAttempt,
    }

    this.#lifecycle = connecting

    const cleanup = () => {
      socket.removeEventListener('open', handleOpen)
      socket.removeEventListener('error', handleError)
    }

    const handleOpen = () => {
      if (this.#lifecycle !== connecting) {
        return
      }

      cleanup()

      const opened: ClientSocketLifecycle = {
        kind: 'opened',
        connection,
        deferred,
        reconnectAttempt,
      }

      this.#setLifecycle(opened)

      if (!this.#isCurrent(opened)) {
        return
      }

      this.#lifecycle = { kind: 'connected', connection }
      this.#emitLifecycle('connect')

      if (this.#onConnected) {
        callClientHandler(this.#onConnected, undefined)
      }

      deferred.resolve()
    }

    const handleError = () => {
      if (this.#lifecycle !== connecting) {
        return
      }

      cleanup()
      deferred.reject(new Error('WebSocket connection failed'))
      const failed: ClientSocketLifecycle = { kind: 'failed', connection, reconnectAttempt }
      this.#setLifecycle(failed)

      if (!automatic || !this.#isCurrent(failed)) {
        return
      }

      // Some environments never follow the error with a close event: end the attempt now.
      const disconnected: DisconnectedLifecycle = { kind: 'disconnected', reconnectAttempt }
      this.#setLifecycle(disconnected)
      socket.close()
      this.#retryAfterAbnormalClosure(disconnected)
    }

    socket.addEventListener('open', handleOpen)
    socket.addEventListener('error', handleError)
    socket.addEventListener('message', (event) => {
      if (this.#owns(connection)) {
        this.#handleIncoming(event.data)
      }
    })
    socket.addEventListener('close', (event) => {
      cleanup()

      if (this.#owns(connection)) {
        this.#handleClose(event)
      }
    })

    return deferred.promise
  }

  disconnect(): void {
    const lifecycle = this.#lifecycle
    const shouldEmitDisconnect = this.state !== 'disconnected'

    if (lifecycle.kind === 'waiting') {
      clearTimeout(lifecycle.timer)
    }

    if (lifecycle.kind === 'opening' || lifecycle.kind === 'connecting' || lifecycle.kind === 'opened') {
      lifecycle.deferred.reject(new Error('Socket disconnected'))
    }

    this.#setLifecycle({ kind: 'disconnected', reconnectAttempt: 0 })

    if (shouldEmitDisconnect) {
      this.#emitLifecycle('disconnect')
    }

    if ('connection' in lifecycle) {
      lifecycle.connection.socket.close()
    }

    this.#rejectPending(new Error('Socket disconnected'))
  }

  onStateChange(handler: EventHandler<ConnectionState>): () => void {
    this.#stateHandlers.add(handler)

    return () => {
      this.#stateHandlers.delete(handler)
    }
  }

  on<T = unknown>(event: string, handler: EventHandler<T>): () => void {
    const handlers = this.#eventHandlers.get(event) ?? new Set()
    handlers.add(handler)
    this.#eventHandlers.set(event, handlers)

    return () => {
      this.off(event, handler)
    }
  }

  off<T = unknown>(event: string, handler: EventHandler<T>): void {
    this.#eventHandlers.get(event)?.delete(handler)
  }

  /**
   * Listens for channel frames (`channel:<name>:event`,
   * `channel:<name>:presence:update`) and lifecycle events. Used by channels.
   */
  onInternal<T = unknown>(event: string, handler: EventHandler<T>): void {
    const handlers = this.#internalHandlers.get(event) ?? new Set<EventHandler<never>>()
    handlers.add(handler)
    this.#internalHandlers.set(event, handlers)
  }

  offInternal<T = unknown>(event: string, handler: EventHandler<T>): void {
    this.#internalHandlers.get(event)?.delete(handler)
  }

  send(message: ClientProtocolMessage): void {
    const socket = this.#connection?.socket

    if (socket?.readyState !== WebSocket.OPEN) {
      return
    }

    socket.send(JSON.stringify(message))
  }

  sendRequest(message: ClientRequestMessage, timeout = 5000): Promise<ChannelAck> {
    return new Promise<ChannelAck>((resolve, reject) => this.request(message, timeout, resolve, reject))
  }

  /** Run the response handler before dispatching the next frame in the same read. */
  request<T extends ChannelAck>(
    message: ClientRequestMessage,
    timeout: number,
    resolve: (response: T) => void,
    reject: (error: Error) => void,
  ): void {
    const socket = this.#connection?.socket

    if (socket?.readyState !== WebSocket.OPEN) {
      reject(new Error('Socket is not connected'))

      return
    }

    const id = String(++this.#requestId)

    const timer = setTimeout(() => {
      this.#pendingRequests.delete(id)
      reject(new Error('Socket request timed out'))
    }, timeout)

    this.#pendingRequests.set(id, { resolve: resolve as PendingRequest['resolve'], reject, timer })

    try {
      socket.send(JSON.stringify({ ...message, id }))
    } catch (error) {
      clearTimeout(timer)
      this.#pendingRequests.delete(id)
      reject(error instanceof Error ? error : new Error('Socket request failed'))
    }
  }

  #handleIncoming(raw: unknown): void {
    const message = this.#parseMessage(raw)

    if (!message) {
      return
    }

    if (message.type === 'ack') {
      this.#resolveAck(message)

      return
    }

    if (message.type === 'event') {
      if (message.channel) {
        if (message.event === 'presence:update') {
          this.#emitInternal(`channel:${message.channel}:presence:update`, message.data)

          return
        }

        this.#emitInternal(`channel:${message.channel}:event`, {
          event: message.event,
          data: message.data,
        })

        return
      }

      this.#emitLocal(message.event, message.data)
    }
  }

  #parseMessage(raw: unknown): IncomingMessage | null {
    try {
      const data = typeof raw === 'string' ? raw : String(raw)
      const message: unknown = JSON.parse(data)

      if (!isRecord(message)) {
        return null
      }

      const succeeded = message.ok === true && message.error === undefined
      const failed = message.ok === false && typeof message.error === 'string' && message.data === undefined
      const isAck = message.type === 'ack' && typeof message.id === 'string' && (succeeded || failed)

      const targetsChannel = message.channel === undefined || typeof message.channel === 'string'
      const isEvent = message.type === 'event' && typeof message.event === 'string' && targetsChannel

      return isAck || isEvent ? (message as IncomingMessage) : null
    } catch {
      return null
    }
  }

  #resolveAck(message: Extract<ServerProtocolMessage, { type: 'ack' }>): void {
    if (!message.id) {
      return
    }

    const pending = this.#pendingRequests.get(message.id)

    if (!pending) {
      return
    }

    clearTimeout(pending.timer)
    this.#pendingRequests.delete(message.id)

    if (message.ok) {
      pending.resolve({ ok: true, data: message.data })
    } else {
      pending.resolve({ ok: false, error: message.error })
    }
  }

  #handleClose(event: CloseEvent): void {
    const lifecycle = this.#lifecycle
    const reconnectAttempt = 'reconnectAttempt' in lifecycle ? lifecycle.reconnectAttempt : 0
    const shouldEmitDisconnect = this.state !== 'disconnected'

    if (lifecycle.kind === 'connecting') {
      lifecycle.deferred.reject(new Error('WebSocket connection failed'))
    }

    const disconnected: DisconnectedLifecycle = { kind: 'disconnected', reconnectAttempt }
    this.#setLifecycle(disconnected)

    if (shouldEmitDisconnect) {
      this.#emitLifecycle('disconnect')
    }

    this.#rejectPending(new Error('Socket disconnected'))

    if (this.#shouldReconnect(event) && this.#lifecycle === disconnected) {
      this.#scheduleReconnect(disconnected)
    }
  }

  #scheduleReconnect(disconnected: DisconnectedLifecycle): void {
    if (!this.#autoReconnect || this.#lifecycle !== disconnected) {
      return
    }

    const backoff = Math.min(this.#reconnectDelay * 2 ** disconnected.reconnectAttempt, this.#reconnectMaxDelay)
    const delay = backoff * (0.5 + this.#random() * 0.5)

    const waiting: WaitingLifecycle = {
      kind: 'waiting',
      reconnectAttempt: disconnected.reconnectAttempt + 1,
      timer: setTimeout(() => {
        if (this.#lifecycle !== waiting) {
          return
        }

        // Failures decide on retries where they happen; the rejection only reaches connect() callers.
        this.#startConnection(waiting.reconnectAttempt, true).catch(() => {})
      }, delay),
    }

    this.#setLifecycle(waiting)
  }

  #retryAfterAbnormalClosure(disconnected: DisconnectedLifecycle): void {
    if (this.#isCurrent(disconnected) && this.#shouldReconnect(abnormalClosureEvent())) {
      this.#scheduleReconnect(disconnected)
    }
  }

  get #connection(): SocketConnection | undefined {
    const lifecycle = this.#lifecycle

    return 'connection' in lifecycle ? lifecycle.connection : undefined
  }

  get #reconnectAttempt(): number {
    const lifecycle = this.#lifecycle

    return 'reconnectAttempt' in lifecycle ? lifecycle.reconnectAttempt : 0
  }

  #owns(connection: SocketConnection): boolean {
    return this.#connection === connection
  }

  #isCurrent(lifecycle: ClientSocketLifecycle): boolean {
    return this.#lifecycle === lifecycle
  }

  #setLifecycle(lifecycle: ClientSocketLifecycle): void {
    const previousState = this.state
    this.#lifecycle = lifecycle
    const state = this.state

    if (previousState !== state) {
      this.#stateHandlers.forEach((handler) => callClientHandler(handler, state))
    }
  }

  #rejectPending(error: Error): void {
    for (const [id, pending] of this.#pendingRequests) {
      clearTimeout(pending.timer)
      this.#pendingRequests.delete(id)
      pending.reject(error)
    }
  }

  // Event data comes from the server unparsed: each handler's type is its caller's promise.
  #emitLocal(event: string, data?: unknown): void {
    this.#eventHandlers.get(event)?.forEach((handler) => callClientHandler(handler as EventHandler<unknown>, data))
  }

  #emitInternal(event: string, data?: unknown): void {
    this.#internalHandlers.get(event)?.forEach((handler) => callClientHandler(handler as EventHandler<unknown>, data))
  }

  #emitLifecycle(event: 'connect' | 'disconnect'): void {
    this.#emitInternal(event)
    this.#emitLocal(event)
  }
}
