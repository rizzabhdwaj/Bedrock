export type NodeRole = 'Leader' | 'Follower' | 'Candidate'

export type NodeStatus = { port: number } & (
  | { online: true; role: NodeRole; term: number; leader?: number; logError?: string; error?: never }
  | { online: false; error: string; role?: never; term?: never; leader?: never; logError?: never }
)

export type LogCell =
  | { state: 'match' | 'differs' | 'present'; term: number; key: string }
  | { state: 'missing' | 'empty' | 'unknown'; term?: never; key?: never }

export type ClusterNode = NodeStatus & {
  lastLogIndex: number | null
  comparison: { divergentAt: number; indexGap?: never } | { indexGap: number; divergentAt?: never } | null
  cells: LogCell[]
}

export type ClusterSnapshot = {
  type: 'nodes'
  sampledAt: number
  referencePort: number | null
  indices: number[]
  nodes: ClusterNode[]
}

export type ClientMessage =
  | { type: 'get-kv'; port: number }
  | { type: 'put'; port: number; key: string; value: string }

export type WriteResult = { ok: true; port: number } | { ok: false; error: string }

export type KVSnapshot = { port: number; values: Record<string, string | null>; sampledAt: number }

export type ServerMessage =
  | ClusterSnapshot
  | ({ type: 'write-result' } & WriteResult)
  | ({ type: 'kv-result' } & (KVSnapshot | { port: number; error: string }))
