import type { ClusterNode, ClusterSnapshot } from '../protocol'

export function Clock({ at }: { at: number }) {
  return <time dateTime={new Date(at).toISOString()}>{new Date(at).toLocaleTimeString()}</time>
}

function gap(node: ClusterNode, referencePort: number | null) {
  if (!node.comparison) return '—'
  if (node.port === referencePort) return 'Reference'
  const { mismatchAt, indexGap } = node.comparison
  return <>
    <span className={indexGap ? 'warn' : undefined}>
      {indexGap ? `${Math.abs(indexGap).toLocaleString()} ${indexGap > 0 ? 'behind' : 'ahead'}` : 'Same length'}
    </span>
    {mismatchAt !== undefined && <span className="warn recent-mismatch">Mismatch at #{mismatchAt.toLocaleString()}</span>}
  </>
}

export default function Cluster({ snapshot, connected }: { snapshot: ClusterSnapshot | null; connected: boolean }) {
  if (!snapshot) return <section><h2>Cluster</h2><p>Waiting for the first node sample…</p></section>
  const { nodes, sampledAt, referencePort } = snapshot
  const reachable = nodes.filter((node) => node.online).length
  const majority = Math.floor(nodes.length / 2) + 1
  return (
      <section>
        <h2>Cluster topology</h2>
        <p className="summary">
          <span className={reachable >= majority ? 'ok' : 'warn'}>{reachable}/{nodes.length} HTTP reachable</span>
          <span>Election majority: {majority} · {reachable >= majority ? 'enough reachable nodes' : 'not enough reachable nodes'}</span>
          <span>{connected ? 'Sampled' : 'Stale since'} <Clock at={sampledAt} /></span>
        </p>
        <div className="table-scroll">
          <table>
            <thead><tr><th>Node</th><th>Health</th><th>Role</th><th>Term</th><th>Reports leader</th><th>Last log index</th><th>Log gap</th></tr></thead>
            <tbody>{nodes.map((node) => (
              <tr key={node.port}>
                <th scope="row">:{node.port}</th>
                <td><span className={node.online ? 'ok' : 'error'} title={node.error}>{node.online ? 'Reachable' : 'Unreachable'}</span></td>
                <td className={node.role === 'Candidate' ? 'warn' : ''}>{node.role === 'Leader' ? <strong>Leader</strong> : node.role ?? '—'}</td>
                <td>{node.term ?? '—'}</td><td>{node.leader ? `:${node.leader}` : '—'}</td>
                <td title={node.logError}>{node.logError ? <span className="error">Unavailable</span> : node.lastLogIndex?.toLocaleString() ?? '—'}</td>
                <td>{gap(node, referencePort)}</td>
              </tr>
            ))}</tbody>
          </table>
        </div>
        <p className="hint">{referencePort ? `Gap is relative to observed leader :${referencePort}. Mismatch checks cover only overlapping recent entries.` : 'No observed leader log to compare against.'} Samples are taken independently.</p>
      </section>
  )
}

// Reliable only between dashboard samples; intermediate transitions may be missed.
// eslint-disable-next-line react-refresh/only-export-components
export function observeChanges(previous: ClusterSnapshot | null, next: ClusterSnapshot): Observation[] {
  if (!previous) return []
  const events: Observation[] = []
  for (const node of next.nodes) {
    const before = previous.nodes.find(({ port }) => port === node.port)
    if (!before) continue
    const prefix = `:${node.port}`
    if (before.online !== node.online) events.push({ source: 'Health', text: `${prefix} became ${node.online ? 'reachable' : 'unreachable'}`, tone: node.online ? 'ok' : 'error' })
    if (!node.online || !before.online) continue
    if (node.role !== before.role || node.term !== before.term || node.leader !== before.leader) {
      events.push({ source: 'Election', text: `${prefix} observed as ${node.role}, term ${node.term}${node.leader ? `, leader :${node.leader}` : ''}` })
    }
    if (Boolean(node.logError) !== Boolean(before.logError)) {
      events.push({ source: 'Log', text: `${prefix} log ${node.logError ? `unavailable (${node.logError})` : 'readable again'}`, tone: node.logError ? 'error' : 'ok' })
    }
    if (node.lastLogIndex !== null && before.lastLogIndex !== null && node.lastLogIndex !== before.lastLogIndex) {
      events.push({ source: 'Log', text: `${prefix} last log index ${before.lastLogIndex} → ${node.lastLogIndex}` })
    }
    if (node.comparison?.mismatchAt && !before.comparison?.mismatchAt) {
      events.push({ source: 'Log', text: `${prefix} has a recent mismatch with the observed leader at #${node.comparison.mismatchAt}`, tone: 'warn' })
    }
  }
  return events.map((event) => ({ ...event, at: next.sampledAt }))
}

export type Observation = {
  source: 'Health' | 'Election' | 'Log' | 'PUT' | 'DELETE' | 'GET' | 'Socket'
  text: string
  tone?: 'ok' | 'warn' | 'error'
  at?: number
}
