import type { ClusterNode, ClusterSnapshot, LogCell } from '../protocol'

const symbols: Record<LogCell['state'], string> = { match: '=', differs: '≠', missing: '–', present: '+', empty: '·', unknown: '?' }

export function Clock({ at }: { at: number }) {
  return <time dateTime={new Date(at).toISOString()}>{new Date(at).toLocaleTimeString()}</time>
}

function gap(node: ClusterNode) {
  if (!node.comparison) return '—'
  const { divergentAt, indexGap } = node.comparison
  if (divergentAt !== undefined) return <span className="warn">Differs at #{divergentAt}</span>
  if (indexGap < 0) return <span className="warn">{Math.abs(indexGap)} ahead</span>
  return indexGap > 0 ? <span className="warn">{indexGap} behind</span> : '0'
}

export default function Cluster({ snapshot, connected }: { snapshot: ClusterSnapshot | null; connected: boolean }) {
  if (!snapshot) return <section><h2>Cluster</h2><p>Waiting for the first node sample…</p></section>
  const { nodes, indices, sampledAt, referencePort } = snapshot
  const reachable = nodes.filter((node) => node.online).length
  const majority = Math.floor(nodes.length / 2) + 1
  return (
    <>
      <section>
        <h2>Cluster topology</h2>
        <p className="summary">
          <span className={reachable >= majority ? 'ok' : 'warn'}>{reachable}/{nodes.length} HTTP reachable</span>
          <span>Election majority: {majority} · {reachable >= majority ? 'enough reachable nodes' : 'not enough reachable nodes'}</span>
          <span>{connected ? 'Sampled' : 'Stale since'} <Clock at={sampledAt} /></span>
        </p>
        <div className="table-scroll">
          <table>
            <thead><tr><th>Node</th><th>Health</th><th>Role</th><th>Term</th><th>Reports leader</th><th>Last log</th><th>Last applied*</th><th>Log gap</th></tr></thead>
            <tbody>{nodes.map((node) => (
              <tr key={node.port}>
                <th scope="row">:{node.port}</th>
                <td><span className={node.online ? 'ok' : 'error'} title={node.error}>{node.online ? 'Reachable' : 'Unreachable'}</span></td>
                <td className={node.role === 'Candidate' ? 'warn' : ''}>{node.role === 'Leader' ? <strong>Leader</strong> : node.role ?? '—'}</td>
                <td>{node.term ?? '—'}</td><td>{node.leader ? `:${node.leader}` : '—'}</td>
                <td title={node.logError}>{node.logError ? <span className="error">Unavailable</span> : node.lastLogIndex ?? '—'}</td>
                <td>{node.lastLogIndex ?? '—'}</td><td>{gap(node)}</td>
              </tr>
            ))}</tbody>
          </table>
        </div>
        <p className="hint">* Locally applied through this index: Bedrock updates the store before appending each log entry. Commit index is unavailable. HTTP reachability does not verify peer connectivity or quorum.</p>
      </section>

      <section>
        <h2>Log comparison</h2>
        <p className="hint">Recent local entries by index. {referencePort ? `Reference: observed leader :${referencePort}. The gap is relative to its log, not a replication progress counter.` : 'No usable leader reference; showing local entries only.'} Node samples are not atomic.</p>
        {indices.length === 0 ? <p>No log entries observed.</p> : (
          <div className="table-scroll">
            <table className="matrix">
              <thead><tr><th>Node</th>{indices.map((index) => <th key={index}>#{index}</th>)}</tr></thead>
              <tbody>{nodes.map((node) => (
                <tr key={node.port}><th scope="row">:{node.port}</th>{node.cells.map(({ state, term, key }, i) => (
                  <td key={indices[i]} className={`cell-${state}`}>
                    <span title={`${state}${term === undefined ? '' : ` · term ${term} · key ${key}`}`}>
                      <span className="sr-only">{state}</span><span aria-hidden="true">{symbols[state]}</span>
                    </span>
                  </td>
                ))}</tr>
              ))}</tbody>
            </table>
          </div>
        )}
        <p className="hint">= Matches at this index · ≠ Differs · – Missing · + Local only · · Empty · ? Unavailable. Hover over a cell for the term and key.</p>
      </section>
    </>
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
    if (node.comparison?.divergentAt && node.comparison.divergentAt !== before.comparison?.divergentAt) {
      events.push({ source: 'Log', text: `${prefix} differs from the observed leader at #${node.comparison.divergentAt}`, tone: 'warn' })
    }
  }
  return events.map((event) => ({ ...event, at: next.sampledAt }))
}

export type Observation = {
  source: 'Health' | 'Election' | 'Log' | 'PUT' | 'GET' | 'Socket'
  text: string
  tone?: 'ok' | 'warn' | 'error'
  at?: number
}
