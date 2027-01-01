import type { ClusterNode, ClusterSnapshot, KVSnapshot, LogEntrySummary, LogPage, NodeRole, NodeStatus } from './protocol.ts'

type SampledEntry = LogEntrySummary & { digest: string }
type SampledPage = Omit<LogPage, 'entries'> & { entries: SampledEntry[] }
type NodeSample = NodeStatus & { hasLeader: boolean; commitIndex: number | null; lastLogIndex: number | null; page?: SampledPage }

export type ClusterSample = {
  snapshot: ClusterSnapshot
  leaderId: number | null
  followerLag: Map<number, number>
}

export function errorMessage(error: unknown): string {
  return error instanceof Error ? error.message : String(error)
}

async function readNode(port: number, path: string): Promise<unknown> {
  const response = await fetch(`http://127.0.0.1:${port}${path}`, {
    redirect: 'error', signal: AbortSignal.timeout(900),
  })
  if (!response.ok) throw new Error(`HTTP ${response.status}`)
  return response.json()
}

async function readNodeText(port: number, path: string): Promise<string> {
  const response = await fetch(`http://127.0.0.1:${port}${path}`, {
    redirect: 'error', signal: AbortSignal.timeout(900),
  })
  if (!response.ok) throw new Error(`HTTP ${response.status}`)
  return response.text()
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value)
}

function isRole(value: unknown): value is NodeRole {
  return value === 'Leader' || value === 'Follower' || value === 'Candidate'
}

function isValue(value: unknown): value is string | null {
  return typeof value === 'string' || value === null
}

function isLogEntry(value: unknown): value is SampledEntry {
  return isRecord(value) && typeof value.index === 'number' && typeof value.term === 'number' &&
    (value.op === 'PUT' || value.op === 'DELETE') && typeof value.key === 'string' && typeof value.digest === 'string'
}

async function readLogPage(port: number, before?: number): Promise<SampledPage> {
  const page = await readNode(port, `/log/page${before === undefined ? '' : `?before=${before}`}`)
  if (!isRecord(page) || typeof page.last_index !== 'number' || !Array.isArray(page.entries) || !page.entries.every(isLogEntry)) {
    throw new Error('Invalid node log page')
  }
  return { lastIndex: page.last_index, entries: page.entries }
}

export async function readLog(port: number, before?: number): Promise<LogPage> {
  const page = await readLogPage(port, before)
  return { lastIndex: page.lastIndex, entries: page.entries.map(({ index, term, op, key }) => ({ index, term, op, key })) }
}

async function sampleNode(port: number): Promise<NodeSample> {
  let node: NodeSample
  try {
    const info = await readNode(port, '/info')
    if (!isRecord(info) || info.id !== port || !isRole(info.role) || typeof info.term !== 'number' ||
        typeof info.has_leader !== 'boolean' || typeof info.commit_index !== 'number' || typeof info.last_log_index !== 'number' ||
        (info.leader_id !== undefined && typeof info.leader_id !== 'number')) {
      throw new Error('Invalid node info response')
    }
    node = {
      port, online: true, role: info.role, term: info.term, leader: info.leader_id,
      hasLeader: info.has_leader, commitIndex: info.commit_index, lastLogIndex: info.last_log_index,
    }
  } catch (error) {
    return { port, online: false, error: errorMessage(error), hasLeader: false, commitIndex: null, lastLogIndex: null }
  }
  try {
    node.page = await readLogPage(port)
  } catch (error) {
    node.logError = errorMessage(error)
  }
  return node
}

export async function sampleCluster(ports: number[]): Promise<ClusterSample> {
  const samples = await Promise.all(ports.map(sampleNode))
  const leaders = samples.filter((node) => node.online).filter(({ role }) => role === 'Leader')
  const [candidate] = leaders
  const leader = candidate && leaders.length === 1 && !samples.some((node) => node.online && node.term > candidate.term)
    ? candidate : null
  const followerLag = new Map<number, number>()
  if (leader) {
    try {
      for (const [peer, lag] of parseFollowerLag(await readNodeText(leader.port, '/metrics'))) {
        if (ports.includes(peer) && peer !== leader.port) followerLag.set(peer, lag)
      }
    } catch {
      // Lag is omitted when the authoritative leader-side metric is unavailable.
    }
  }
  const reference = leader?.page
  const digests = new Map(reference?.entries.map(({ index, digest }) => [index, digest]))
  const nodes = samples.map(({ page, ...node }): ClusterNode => {
    const mismatch = page?.entries.find(({ index, digest }) => digests.has(index) && digests.get(index) !== digest)
    return {
      ...node, lastLogIndex: page?.lastIndex ?? node.lastLogIndex,
      comparison: page && reference ? { indexGap: reference.lastIndex - page.lastIndex, mismatchAt: mismatch?.index } : null,
    }
  })

  return {
    snapshot: { type: 'nodes', sampledAt: Date.now(), referencePort: leader?.page ? leader.port : null, nodes },
    leaderId: leader?.port ?? null,
    followerLag,
  }
}

export function parseFollowerLag(exposition: string): Map<number, number> {
  const lag = new Map<number, number>()
  for (const line of exposition.split(/\r?\n/)) {
    const match = /^bedrock_raft_follower_lag_entries\{peer="([1-9][0-9]*)"\}\s+([0-9]+(?:\.[0-9]+)?(?:[eE][+-]?[0-9]+)?)$/.exec(line)
    if (!match) continue
    const peer = Number(match[1])
    const value = Number(match[2])
    if (Number.isSafeInteger(peer) && Number.isFinite(value) && value >= 0) lag.set(peer, value)
  }
  return lag
}

function isKVValues(value: unknown): value is KVSnapshot['values'] {
  return isRecord(value) && Object.values(value).every(isValue)
}

export async function readValues(port: number): Promise<KVSnapshot['values']> {
  const values = await readNode(port, '/kv')
  if (!isKVValues(values)) throw new Error('Invalid KV snapshot response')
  return values
}
