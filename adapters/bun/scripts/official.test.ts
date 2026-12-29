import { runConformanceTests } from '@durable-streams/server-conformance-tests'

const baseUrl = process.env.CONFORMANCE_TEST_URL
if (!baseUrl) throw new Error('Use bun run conformance to start an isolated server')
runConformanceTests({ baseUrl, subscriptions: process.env.STREAMS_HOST !== 'native' })
