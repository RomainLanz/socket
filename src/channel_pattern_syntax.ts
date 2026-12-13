/**
 * Pattern parsing and matching semantics are adapted from @poppinss/matchit.
 * Copyright 2020 Harminder Virk and contributors, used under the MIT license.
 * See the repository LICENSE.md for the license text.
 */

const SEPARATOR = '/'
const SLASH_CODE = 47
const COLON_CODE = 58
const ASTERISK_CODE = 42
const QUESTION_MARK_CODE = 63
const DOT_CODE = 46

type ChannelPatternSegment =
  | { readonly kind: 'static'; readonly value: string }
  | {
      readonly kind: 'parameter'
      readonly name: string
      readonly optional: boolean
      readonly suffix: string
    }
  | { readonly kind: 'wildcard'; readonly name: string }

/**
 * Parsed syntax used to validate generated channel bindings.
 */
export abstract class ChannelPatternSyntax {
  readonly canonicalPattern: string
  protected readonly segments: readonly ChannelPatternSegment[]

  protected constructor(value: string) {
    this.canonicalPattern = ChannelPatternSyntax.#normalize(value)

    const segments: ChannelPatternSegment[] =
      this.canonicalPattern === SEPARATOR
        ? [{ kind: 'static', value: SEPARATOR }]
        : ChannelPatternSyntax.#parse(this.canonicalPattern)

    this.segments = Object.freeze(segments.map((segment) => Object.freeze(segment)))
  }

  static #parse(pattern: string): ChannelPatternSegment[] {
    const segments: ChannelPatternSegment[] = []
    let remaining = pattern
    let index = -1
    let length = remaining.length

    while (++index < length) {
      const character = remaining.charCodeAt(index)

      if (character === ASTERISK_CODE) {
        // A wildcard consumes the rest of the pattern.
        segments.push({ kind: 'wildcard', name: remaining.slice(index) })
        continue
      }

      let end = index

      if (character === COLON_CODE) {
        const parameter = ChannelPatternSyntax.#readParameter(remaining.slice(index))
        segments.push(parameter.segment)
        end += parameter.length
      } else {
        while (end < length && remaining.charCodeAt(end) !== SLASH_CODE) {
          end++
        }

        segments.push({ kind: 'static', value: remaining.slice(index, end) })
      }

      remaining = remaining.slice(end)
      length -= end
      index = 0
    }

    return segments
  }

  /**
   * Reads a parameter such as `:name`, `:name?`, or `:name.json` from the start of `text`,
   * up to the next slash.
   */
  static #readParameter(text: string) {
    let index = 0
    let optional = false
    let marker = 0
    let suffix = ''

    while (index < text.length && text.charCodeAt(index) !== SLASH_CODE) {
      const character = text.charCodeAt(index)

      if (character === QUESTION_MARK_CODE) {
        marker = index
        optional = true
      } else if (character === DOT_CODE && suffix.length === 0) {
        marker = index
        suffix = text.slice(index)
      }

      index++
    }

    const segment: ChannelPatternSegment = { kind: 'parameter', name: text.slice(1, marker || index), optional, suffix }

    return { segment, length: index }
  }

  static #normalize(value: string): string {
    if (value === SEPARATOR) {
      return value
    }

    // Remove one leading slash and one trailing slash. This keeps Matchit behavior.
    let normalized = value

    if (normalized.charCodeAt(0) === SLASH_CODE) {
      normalized = normalized.slice(1)
    }

    if (normalized.charCodeAt(normalized.length - 1) === SLASH_CODE) {
      normalized = normalized.slice(0, -1)
    }

    return normalized
  }
}
