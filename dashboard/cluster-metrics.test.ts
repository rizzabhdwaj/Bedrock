import assert from 'node:assert/strict'
import test from 'node:test'
import { renderClusterMetrics } from './cluster-metrics.ts'
import type { ClusterNode, NodeRole } from './protocol.ts'

type OnlineOverrides = Partial<Pick<Extract<ClusterNode, { online: true }>, 'term' | 'leader' | 'logError' | 'hasLeader' | 'commitIndex' | 'lastLogIndex' | 'comparison'>>

function online(port: number, role: NodeRole, overrides: OnlineOverrides = {}): ClusterNode {
  return {
    port, online: true, role, term: overrides.term ?? 7, leader: overrides.leader ?? 8080,
    hasLeader: overrides.hasLeader ?? true, commitIndex: overrides.commitIndex ?? 12,
    lastLogIndex: overrides.lastLogIndex ?? 13, comparison: overrides.comparison ?? null, logError: overrides.logError,
  }
}

function offline(port: number): ClusterNode {
  return { port, online: false, error: 'connection refused', hasLeader: false, commitIndex: null, lastLogIndex: null, comparison: null }
}

test('exports bounded node, role, leader, link, and leader-reported lag metrics', () => {
  const exposition = renderClusterMetrics([8080, 8081, 8082], {
    nodes: [online(8080, 'Leader'), online(8081, 'Follower'), online(8082, 'Follower')],
    leaderId: 8080,
    followerLag: new Map([[8081, 3], [8082, 0]]),
  })

  assert.match(exposition, /bedrock_cluster_node_info\{node_id="8080",address="127\.0\.0\.1:8080"\} 1/)
  assert.match(exposition, /bedrock_cluster_node_role\{node_id="8080",role="leader"\} 1/)
  assert.match(exposition, /bedrock_cluster_node_role\{node_id="8080",role="follower"\} 0/)
  assert.match(exposition, /bedrock_cluster_leader_info\{leader_id="8080"\} 1/)
  assert.match(exposition, /bedrock_cluster_replication_link\{leader_id="8080",follower_id="8081"\} 1/)
  assert.match(exposition, /bedrock_cluster_peer_lag_entries\{leader_id="8080",follower_id="8081"\} 3/)
  assert.match(exposition, /bedrock_cluster_peer_lag_entries\{leader_id="8080",follower_id="8082"\} 0/)
  assert.match(exposition, /bedrock_cluster_node_count 3/)
  assert.match(exposition, /bedrock_cluster_reachable_nodes 3/)
})

test('exports exactly five configured node records in a normal five-node cluster', () => {
  const ports = [8080, 8081, 8082, 8083, 8084]
  const exposition = renderClusterMetrics(ports, {
    nodes: [online(8080, 'Leader'), ...ports.slice(1).map((port) => online(port, 'Follower'))],
    leaderId: 8080,
    followerLag: new Map(ports.slice(1).map((port, index) => [port, index])),
  })
  assert.equal([...exposition.matchAll(/^bedrock_cluster_node_info\{/gm)].length, 5)
  assert.equal([...exposition.matchAll(/^bedrock_cluster_node_reachable\{/gm)].length, 5)
  assert.equal([...exposition.matchAll(/^bedrock_cluster_replication_link\{/gm)].length, 4)
  assert.match(exposition, /bedrock_cluster_reachable_nodes 5/)
})

test('leadership transition drops old leader and links, and follows consecutive changes', () => {
  const ports = [8080, 8081, 8082]
  const second = renderClusterMetrics(ports, {
    nodes: [online(8080, 'Follower', { leader: 8081 }), online(8081, 'Leader'), online(8082, 'Follower', { leader: 8081 })],
    leaderId: 8081,
    followerLag: new Map([[8080, 1], [8082, 2]]),
  })
  assert.match(second, /bedrock_cluster_leader_info\{leader_id="8081"\} 1/)
  assert.doesNotMatch(second, /leader_id="8080"/)
  assert.match(second, /bedrock_cluster_replication_link\{leader_id="8081",follower_id="8080"\} 1/)

  const noLeader = renderClusterMetrics(ports, {
    nodes: [online(8080, 'Candidate', { hasLeader: false }), online(8081, 'Follower'), online(8082, 'Follower')],
    leaderId: null,
    followerLag: new Map(),
  })
  assert.doesNotMatch(noLeader, /bedrock_cluster_leader_info\{/)
  assert.doesNotMatch(noLeader, /bedrock_cluster_replication_link\{/)
  assert.doesNotMatch(noLeader, /bedrock_cluster_peer_lag_entries\{/)

  const third = renderClusterMetrics(ports, {
    nodes: [online(8080, 'Follower', { leader: 8082 }), online(8081, 'Follower', { leader: 8082 }), online(8082, 'Leader')],
    leaderId: 8082,
    followerLag: new Map([[8080, 3], [8081, 1]]),
  })
  assert.match(third, /bedrock_cluster_leader_info\{leader_id="8082"\} 1/)
  assert.doesNotMatch(third, /bedrock_cluster_leader_info\{leader_id="8080"\}/)
  assert.doesNotMatch(third, /leader_id="8081"/)
  assert.match(third, /bedrock_cluster_peer_lag_entries\{leader_id="8082",follower_id="8080"\} 3/)
})

test('unreachable peers are zeroed, omitted from node state, and recover without stale role data', () => {
  const ports = [8080, 8081, 8082]
  const disconnected = renderClusterMetrics(ports, {
    nodes: [online(8080, 'Leader'), offline(8081), online(8082, 'Follower')],
    leaderId: 8080,
    followerLag: new Map([[8082, 0]]),
  })
  assert.match(disconnected, /bedrock_cluster_node_reachable\{node_id="8081"\} 0/)
  assert.match(disconnected, /bedrock_cluster_node_role\{node_id="8081",role="leader"\} 0/)
  assert.doesNotMatch(disconnected, /bedrock_cluster_node_term\{node_id="8081"\}/)
  assert.doesNotMatch(disconnected, /bedrock_cluster_peer_lag_entries\{leader_id="8080",follower_id="8081"\}/)
  assert.match(disconnected, /bedrock_cluster_reachable_nodes 2/)

  const recovered = renderClusterMetrics(ports, {
    nodes: [online(8080, 'Leader'), online(8081, 'Follower'), online(8082, 'Follower')],
    leaderId: 8080,
    followerLag: new Map([[8081, 4], [8082, 0]]),
  })
  assert.match(recovered, /bedrock_cluster_node_reachable\{node_id="8081"\} 1/)
  assert.match(recovered, /bedrock_cluster_node_role\{node_id="8081",role="follower"\} 1/)
  assert.match(recovered, /bedrock_cluster_peer_lag_entries\{leader_id="8080",follower_id="8081"\} 4/)
})

test('omits unavailable authoritative lag instead of reporting zero', () => {
  const exposition = renderClusterMetrics([8080, 8081], {
    nodes: [online(8080, 'Leader'), online(8081, 'Follower')], leaderId: 8080, followerLag: new Map(),
  })
  assert.match(exposition, /bedrock_cluster_replication_link\{leader_id="8080",follower_id="8081"\} 1/)
  assert.doesNotMatch(exposition, /bedrock_cluster_peer_lag_entries\{/)
})

test('starts with clean reachability and no stale leader or links after backend restart', () => {
  const exposition = renderClusterMetrics([8080, 8081, 8082])
  assert.match(exposition, /bedrock_cluster_node_reachable\{node_id="8080"\} 0/)
  assert.match(exposition, /bedrock_cluster_reachable_nodes 0/)
  assert.doesNotMatch(exposition, /bedrock_cluster_leader_info\{/)
  assert.doesNotMatch(exposition, /bedrock_cluster_replication_link\{/)
  assert.doesNotMatch(exposition, /bedrock_cluster_peer_lag_entries\{/)
})
