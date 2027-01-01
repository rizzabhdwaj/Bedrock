export type NodeRole = 'Leader' | 'Follower' | 'Candidate'

export type NodeStatus = { port: number } & (
  | { online: true; role: NodeRole; term: number; leader?: number; logError?: string; error?: never }
  | { online: false; error: string; role?: never; term?: never; leader?: never; logError?: never }
)

export type LogEntrySummary = { index: number; term: number; op: 'PUT' | 'DELETE'; key: string }
export type LogPage = { lastIndex: number; entries: LogEntrySummary[] }

export type ClusterNode = NodeStatus & {
  hasLeader: boolean
  commitIndex: number | null
  lastLogIndex: number | null
  comparison: { indexGap: number; mismatchAt?: number } | null
}

export type ClusterSnapshot = {
  type: 'nodes'
  sampledAt: number
  referencePort: number | null
  nodes: ClusterNode[]
}

export type ClientMessage =
  | { type: 'get-kv'; port: number }
  | { type: 'get-log'; port: number; before?: number }
  | { type: 'put'; port: number; key: string; value: string }
  | { type: 'delete'; port: number; key: string }

export type WriteReply = { ok: true; port: number } | { ok: false; error: string }
export type WriteResult = { operation: 'PUT' | 'DELETE' } & WriteReply

export type KVSnapshot = { port: number; values: Record<string, string | null>; sampledAt: number }

export type ServerMessage =
  | ClusterSnapshot
  | ({ type: 'write-result' } & WriteResult)
  | ({ type: 'kv-result' } & (KVSnapshot | { port: number; error: string }))
  | ({ type: 'log-result'; port: number } & (LogPage | { error: string }))
