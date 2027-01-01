import assert from 'node:assert/strict'
import test from 'node:test'
import { parseFollowerLag, sampleCluster } from './cluster-state.ts'

test('parses only bounded numeric follower lag samples', () => {
  const result = parseFollowerLag([
    '# HELP bedrock_raft_follower_lag_entries Leader log entries not confirmed on a follower.',
    'bedrock_raft_follower_lag_entries{peer="8081"} 2',
    'bedrock_raft_follower_lag_entries{peer="8082"} 0',
    'bedrock_raft_follower_lag_entries{peer="8083"} NaN',
    'bedrock_raft_follower_lag_entries{peer="8084"} -1',
  ].join('\n'))
  assert.deepEqual([...result], [[8081, 2], [8082, 0]])
})

test('uses the existing topology samples and reads lag only from the uniquely identified leader', async () => {
  const originalFetch = globalThis.fetch
  const calls: string[] = []
  globalThis.fetch = (async (input: RequestInfo | URL) => {
    const url = String(input)
    calls.push(url)
    const port = Number(new URL(url).port)
    if (url.endsWith('/info')) {
      const role = port === 8081 ? 'Leader' : 'Follower'
      return Response.json({ id: port, role, term: 9, leader_id: 8081, has_leader: true, commit_index: 11, last_log_index: 12 })
    }
    if (url.endsWith('/log/page')) return Response.json({ last_index: 12, entries: [] })
    if (url.endsWith('/metrics')) return new Response('bedrock_raft_follower_lag_entries{peer="8080"} 1\nbedrock_raft_follower_lag_entries{peer="8082"} 4\n')
    return new Response('', { status: 404 })
  }) as typeof fetch
  try {
    const sample = await sampleCluster([8080, 8081, 8082])
    assert.equal(sample.leaderId, 8081)
    assert.deepEqual([...sample.followerLag], [[8080, 1], [8082, 4]])
    assert.equal(sample.snapshot.nodes.find(({ port }) => port === 8082)?.commitIndex, 11)
    assert.deepEqual(calls.filter((url) => url.endsWith('/metrics')), ['http://127.0.0.1:8081/metrics'])
  } finally {
    globalThis.fetch = originalFetch
  }
})
