/**
 * Replaces a global such as WebSocket with a test double, and returns a function
 * that puts the original back.
 *
 * cleanup(replaceGlobal('WebSocket', FakeWebSocket))
 */
export function replaceGlobal(name: string, value: unknown): () => void {
  const original = Object.getOwnPropertyDescriptor(globalThis, name)
  Object.defineProperty(globalThis, name, { configurable: true, writable: true, value })

  return () => {
    Object.defineProperty(globalThis, name, original ?? { configurable: true, writable: true, value: undefined })
  }
}
