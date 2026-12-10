import { createHash } from 'node:crypto'
import type { ClusterNode, ClusterSnapshot, KVSnapshot, LogCell, NodeRole, NodeStatus } from './protocol.ts'

const RECENT_ENTRIES = 12

type LogEntry = { index: number; term: number; command: { key: string; value: string | null; delete?: boolean } }
type SampledEntry = { index: number; term: number; key: string; digest: string }
type NodeSample = NodeStatus & { entries?: SampledEntry[] }

export function errorMessage(error: unknown): string {
  return error instanceof Error ? error.message : String(error)
}

async function readNode(port: number, path: '/info' | '/log' | '/kv'): Promise<unknown> {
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

function isLogEntry(value: unknown): value is LogEntry {
  return isRecord(value) && typeof value.index === 'number' && typeof value.term === 'number' &&
    isRecord(value.command) && typeof value.command.key === 'string' && isValue(value.command.value) &&
    (value.command.delete === undefined || typeof value.command.delete === 'boolean')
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
    const log = await readNode(port, '/log')
    if (!Array.isArray(log) || !log.every(isLogEntry)) throw new Error('Invalid node log response')
    node.entries = log.map(({ index, term, command }) => ({
      index, term, key: command.key,
      digest: createHash('sha256').update(JSON.stringify([term, command.key, command.value, command.delete === true])).digest('hex'),
    }))
  } catch (error) {
    node.logError = errorMessage(error)
  }
  return node
}

function lastIndex(entries: SampledEntry[]): number {
  return entries.at(-1)?.index ?? 0
}

export async function sampleCluster(ports: number[]): Promise<ClusterSnapshot> {
  const samples = await Promise.all(ports.map(sampleNode))
  const leaders = samples.filter((node) => node.online).filter(({ role }) => role === 'Leader')
  const [candidate] = leaders
  const leader = candidate && leaders.length === 1 && !samples.some((node) => node.online && node.term > candidate.term)
    ? candidate : null
  const end = Math.max(0, ...samples.map(({ entries }) => entries ? lastIndex(entries) : 0))
  const first = Math.max(1, end - RECENT_ENTRIES + 1)
  const indices = Array.from({ length: end - first + 1 }, (_, i) => first + i)

  const nodes = samples.map(({ entries, ...node }): ClusterNode => {
    const lastLogIndex = entries ? lastIndex(entries) : null
    let comparison: ClusterNode['comparison'] = null
    const referenceEntries = leader?.entries
    if (referenceEntries && entries && lastLogIndex !== null) {
      const mismatch = entries.findIndex((entry, i) => i < referenceEntries.length && entry.digest !== referenceEntries[i].digest)
      comparison = mismatch >= 0 ? { divergentAt: entries[mismatch].index } : { indexGap: lastIndex(referenceEntries) - lastLogIndex }
    }
    const cells = indices.map((index): LogCell => {
      const entry = entries?.[index - 1]
      const reference = leader?.entries?.[index - 1]
      if (!entries) return { state: 'unknown' }
      if (!entry) return { state: reference ? 'missing' : 'empty' }
      const state = reference ? (entry.digest === reference.digest ? 'match' : 'differs') : 'present'
      return { state, term: entry.term, key: entry.key }
    })
    return { ...node, lastLogIndex, comparison, cells }
  })

  return { type: 'nodes', sampledAt: Date.now(), referencePort: leader?.entries ? leader.port : null, indices, nodes }
}

function isKVValues(value: unknown): value is KVSnapshot['values'] {
  return isRecord(value) && Object.values(value).every(isValue)
}

export async function readValues(port: number): Promise<KVSnapshot['values']> {
  const values = await readNode(port, '/kv')
  if (!isKVValues(values)) throw new Error('Invalid KV snapshot response')
  return values
}
