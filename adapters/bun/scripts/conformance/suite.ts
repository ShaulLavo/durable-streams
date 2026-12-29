import { fileURLToPath } from 'node:url'
export function runSuite(baseUrl: string, host: 'bun' | 'native') {
  const child = Bun.spawn(
    [
      'node',
      fileURLToPath(new URL('vitest.mjs', import.meta.resolve('vitest/package.json'))),
      'run',
      'scripts/conformance/official.test.ts',
      '--reporter=verbose',
    ],
    {
      env: { ...process.env, CONFORMANCE_TEST_URL: baseUrl, STREAMS_HOST: host, NO_COLOR: '1' },
      stdout: 'inherit',
      stderr: 'inherit',
    },
  )
  return child.exited
}
