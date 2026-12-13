import { boringnodePreset } from '@boringnode/tooling/oxlint'

export default boringnodePreset({
  rules: {
    // A WebSocket library carries user payloads it cannot know, so these
    // rules flag the transport boundary itself rather than unsafe code.
    'anti-slop/require-safety-comment-for-type-assertion': 'off',
    'anti-slop/no-unknown-parameters': 'off',
    'anti-slop/no-unknown-returns': 'off',
    'anti-slop/no-runtime-typeof': 'off',
    'anti-slop/no-unsafe-dictionary-type': 'off',
  },
  overrides: [
    {
      // require-readable-spacing crashes on `declare module` blocks in @boringnode/tooling 0.1.0.
      files: ['providers/socket_provider.ts'],
      rules: { 'anti-slop/require-readable-spacing': 'off' },
    },
  ],
})
