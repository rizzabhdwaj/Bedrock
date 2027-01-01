import type { ClusterNode } from './protocol.ts'

export type ClusterMetricsSample = {
  nodes: ClusterNode[]
  leaderId: number | null
  followerLag: ReadonlyMap<number, number>
}

const roles = ['leader', 'follower', 'candidate'] as const
type ReachableNode = Extract<ClusterNode, { online: true }>

function label(value: string): string {
  return value.replaceAll('\\', '\\\\').replaceAll('"', '\\"').replaceAll('\n', '\\n')
}

function metric(name: string, labels: Record<string, string>, value: number): string {
  const suffix = Object.entries(labels).map(([key, item]) => `${key}="${label(item)}"`).join(',')
  return `${name}{${suffix}} ${Number.isFinite(value) ? value : 0}`
}

export function renderClusterMetrics(ports: number[], sample?: ClusterMetricsSample): string {
  const byPort = new Map(sample?.nodes.map((node) => [node.port, node]) ?? [])
  const reachable = ports.filter((port) => byPort.get(port)?.online).length
  const lines = [
    '# HELP bedrock_cluster_node_info Configured Bedrock cluster node and its address.',
    '# TYPE bedrock_cluster_node_info gauge',
    ...ports.map((port) => metric('bedrock_cluster_node_info', { node_id: String(port), address: `127.0.0.1:${port}` }, 1)),
    '# HELP bedrock_cluster_node_reachable Whether the configured node responds to the topology poll.',
    '# TYPE bedrock_cluster_node_reachable gauge',
    ...ports.map((port) => metric('bedrock_cluster_node_reachable', { node_id: String(port) }, byPort.get(port)?.online ? 1 : 0)),
    '# HELP bedrock_cluster_node_role Whether a reachable node currently reports a Raft role.',
    '# TYPE bedrock_cluster_node_role gauge',
  ]

  for (const port of ports) {
    const node = byPort.get(port)
    for (const role of roles) {
      lines.push(metric('bedrock_cluster_node_role', { node_id: String(port), role }, node?.online && node.role.toLowerCase() === role ? 1 : 0))
    }
  }

  for (const [name, help, valueFor] of [
    ['bedrock_cluster_node_term', 'Current Raft term reported by a reachable node.', (node: ReachableNode) => node.term],
    ['bedrock_cluster_node_commit_index', 'Current committed log index reported by a reachable node.', (node: ReachableNode) => node.commitIndex ?? 0],
    ['bedrock_cluster_node_last_log_index', 'Last local log index reported by a reachable node.', (node: ReachableNode) => node.lastLogIndex ?? 0],
  ] as const) {
    lines.push(`# HELP ${name} ${help}`, `# TYPE ${name} gauge`)
    for (const port of ports) {
      const node = byPort.get(port)
      if (node?.online) lines.push(metric(name, { node_id: String(port) }, valueFor(node)))
    }
  }

  lines.push(
    '# HELP bedrock_cluster_node_has_leader Whether a reachable node knows a Raft leader.',
    '# TYPE bedrock_cluster_node_has_leader gauge',
    ...ports.map((port) => {
      const node = byPort.get(port)
      return metric('bedrock_cluster_node_has_leader', { node_id: String(port) }, node?.online && node.hasLeader ? 1 : 0)
    }),
    '# HELP bedrock_cluster_leader_info The uniquely identified current cluster leader.',
    '# TYPE bedrock_cluster_leader_info gauge',
  )
  if (sample?.leaderId !== null && sample?.leaderId !== undefined && ports.includes(sample.leaderId)) {
    lines.push(metric('bedrock_cluster_leader_info', { leader_id: String(sample.leaderId) }, 1))
  }

  lines.push(
    '# HELP bedrock_cluster_node_count Number of configured Bedrock cluster nodes.',
    '# TYPE bedrock_cluster_node_count gauge',
    `bedrock_cluster_node_count ${ports.length}`,
    '# HELP bedrock_cluster_reachable_nodes Number of nodes responding to the topology poll.',
    '# TYPE bedrock_cluster_reachable_nodes gauge',
    `bedrock_cluster_reachable_nodes ${reachable}`,
    '# HELP bedrock_cluster_replication_link Configured leader-to-follower relationship in the current cluster view.',
    '# TYPE bedrock_cluster_replication_link gauge',
    '# HELP bedrock_cluster_peer_lag_entries Leader-reported replication lag for a follower, in log entries.',
    '# TYPE bedrock_cluster_peer_lag_entries gauge',
  )
  if (sample?.leaderId !== null && sample?.leaderId !== undefined && ports.includes(sample.leaderId)) {
    for (const followerId of ports) {
      if (followerId === sample.leaderId) continue
      const labels = { leader_id: String(sample.leaderId), follower_id: String(followerId) }
      lines.push(metric('bedrock_cluster_replication_link', labels, 1))
      const lag = sample.followerLag.get(followerId)
      if (byPort.get(followerId)?.online && lag !== undefined && Number.isFinite(lag) && lag >= 0) {
        lines.push(metric('bedrock_cluster_peer_lag_entries', labels, lag))
      }
    }
  }
  return `${lines.join('\n')}\n`
}
