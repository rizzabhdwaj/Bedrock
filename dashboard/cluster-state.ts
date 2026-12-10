import type { ClusterNode, ClusterSnapshot, KVSnapshot, LogEntrySummary, LogPage, NodeRole, NodeStatus } from './protocol.ts'

type SampledEntry = LogEntrySummary & { digest: string }
type SampledPage = Omit<LogPage, 'entries'> & { entries: SampledEntry[] }
type NodeSample = NodeStatus & { page?: SampledPage }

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
    if (!isRecord(info) || !isRole(info.role) || typeof info.term !== 'number' ||
        (info.leader_id !== undefined && typeof info.leader_id !== 'number')) {
      throw new Error('Invalid node info response')
    }
    node = { port, online: true, role: info.role, term: info.term, leader: info.leader_id }
  } catch (error) {
    return { port, online: false, error: errorMessage(error) }
  }
  try {
    node.page = await readLogPage(port)
  } catch (error) {
    node.logError = errorMessage(error)
  }
  return node
}

export async function sampleCluster(ports: number[]): Promise<ClusterSnapshot> {
  const samples = await Promise.all(ports.map(sampleNode))
  const leaders = samples.filter((node) => node.online).filter(({ role }) => role === 'Leader')
  const [candidate] = leaders
  const leader = candidate && leaders.length === 1 && !samples.some((node) => node.online && node.term > candidate.term)
    ? candidate : null
  const reference = leader?.page
  const digests = new Map(reference?.entries.map(({ index, digest }) => [index, digest]))
  const nodes = samples.map(({ page, ...node }): ClusterNode => {
    const mismatch = page?.entries.find(({ index, digest }) => digests.has(index) && digests.get(index) !== digest)
    return {
      ...node, lastLogIndex: page?.lastIndex ?? null,
      comparison: page && reference ? { indexGap: reference.lastIndex - page.lastIndex, mismatchAt: mismatch?.index } : null,
    }
  })

  return { type: 'nodes', sampledAt: Date.now(), referencePort: leader?.page ? leader.port : null, nodes }
}

function isKVValues(value: unknown): value is KVSnapshot['values'] {
  return isRecord(value) && Object.values(value).every(isValue)
}

export async function readValues(port: number): Promise<KVSnapshot['values']> {
  const values = await readNode(port, '/kv')
  if (!isKVValues(values)) throw new Error('Invalid KV snapshot response')
  return values
}
