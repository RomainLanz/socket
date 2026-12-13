/**
 * Returns a value the test expects to exist, or fails the test when it is missing.
 *
 * const pattern = present(BindableChannelPattern.parse('chat/:roomId'))
 */
export function present<T>(value: T | null | undefined): T {
  if (value === null || value === undefined) {
    throw new Error(`Expected a value, got ${value}`)
  }

  return value
}
