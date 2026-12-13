export function reportClientError(error: unknown): void {
  try {
    const reportError = (globalThis as typeof globalThis & { reportError?: (error: unknown) => void }).reportError

    if (typeof reportError === 'function') {
      reportError(error)
    } else {
      console.error(error)
    }
  } catch {
    // Error reporting must never affect socket state or create another rejected promise.
  }
}

/**
 * Calls an application callback without letting its error or rejected promise reach the socket.
 */
export function callClientHandler<Data>(handler: (data: Data) => unknown, data: Data): void {
  try {
    const result = handler(data)

    if (result && typeof (result as PromiseLike<unknown>).then === 'function') {
      void Promise.resolve(result).catch(reportClientError)
    }
  } catch (error) {
    reportClientError(error)
  }
}
