import { useEffect, useRef, useState } from 'react'
import Cluster, { Clock, observeChanges } from './Cluster'
import type { Observation } from './Cluster'
import type { ClientMessage, ClusterNode, ClusterSnapshot, KVSnapshot, LogPage, ServerMessage } from '../protocol'

type NodeSelectProps = { nodes: ClusterNode[]; value: string; onChange: (port: string) => void }
type ReadState = { status: 'pending' } | { status: 'error'; error: string } | { status: 'ready'; snapshot: KVSnapshot }
type LogState = { status: 'pending' } | { status: 'error'; error: string } | { status: 'ready'; page: LogPage; port: number }
type WriteState = { status: 'pending' | 'ok' | 'error'; text: string }
type RecordedEvent = Observation & { id: number; at: number }

function NodeSelect({ nodes, value, onChange }: NodeSelectProps) {
  return <select value={value} onChange={(event) => onChange(event.target.value)}>
    <option value="">Choose node</option>
    {nodes.map((node) => <option key={node.port} value={node.port} disabled={!node.online}>
      :{node.port} · {node.online ? node.role : 'Unreachable'}
    </option>)}
  </select>
}

function displayValue(value: string | null) {
  if (value === null || value === '') return '""'
  try {
    return new TextDecoder('utf-8', { fatal: true, ignoreBOM: true }).decode(Uint8Array.from(atob(value), (c) => c.charCodeAt(0)))
  } catch {
    return `Base64: ${value}`
  }
}

export default function App() {
  const socket = useRef<WebSocket | null>(null)
  const previous = useRef<ClusterSnapshot | null>(null)
  const eventId = useRef(0)
  const [connection, setConnection] = useState('Connecting…')
  const [snapshot, setSnapshot] = useState<ClusterSnapshot | null>(null)
  const [events, setEvents] = useState<RecordedEvent[]>([])
  const [port, setPort] = useState('')
  const [key, setKey] = useState('')
  const [value, setValue] = useState('')
  const [write, setWrite] = useState<WriteState | null>(null)
  const [readPort, setReadPort] = useState('')
  const [read, setRead] = useState<ReadState | null>(null)
  const [logPort, setLogPort] = useState('')
  const [log, setLog] = useState<LogState | null>(null)
  const [filter, setFilter] = useState('')

  useEffect(() => {
    let stopped = false
    let retry: number | undefined
    function record(entries: Observation[]) {
      if (!entries.length) return
      const withIds = entries.map((entry) => ({ ...entry, at: entry.at ?? Date.now(), id: ++eventId.current }))
      setEvents((current) => [...withIds.reverse(), ...current].slice(0, 60))
    }
    function connect() {
      const ws = new WebSocket(`ws://${window.location.host}/cluster-socket`)
      socket.current = ws
      ws.onopen = () => { if (!stopped) setConnection('Connected') }
      ws.onmessage = ({ data }: MessageEvent<unknown>) => {
        if (stopped || typeof data !== 'string') return
        const message: ServerMessage = JSON.parse(data)
        if (message.type === 'nodes') {
          record(observeChanges(previous.current, message))
          previous.current = message
          setSnapshot(message)
        } else if (message.type === 'write-result') {
          const text = message.ok ? `${message.operation} accepted · :${message.port} returned HTTP 204` : message.error
          setWrite({ text, status: message.ok ? 'ok' : 'error' })
          record([{ source: message.operation, text, tone: message.ok ? 'ok' : 'error' }])
          if (message.ok && message.operation === 'DELETE') send({ type: 'get-kv', port: message.port })
        } else if (message.type === 'kv-result') {
          if ('error' in message) {
            const error = `:${message.port} · ${message.error}`
            setRead({ status: 'error', error })
            record([{ source: 'GET', text: error, tone: 'error' }])
          } else {
            setRead({ status: 'ready', snapshot: message })
          }
        } else if (message.type === 'log-result') {
          setLog('error' in message ? { status: 'error', error: `:${message.port} · ${message.error}` }
            : { status: 'ready', page: message, port: message.port })
        }
      }
      ws.onclose = () => {
        if (stopped) return
        setConnection('Disconnected · retrying')
        record([{ source: 'Socket', text: 'Dashboard connection closed', tone: 'error' }])
        setWrite((current) => current?.status === 'pending'
          ? { text: 'Connection lost. Check node-local state before retrying.', status: 'error' } : current)
        setRead((current) => current?.status === 'pending'
          ? { status: 'error', error: 'Connection lost. Retry the GET.' } : current)
        setLog((current) => current?.status === 'pending'
          ? { status: 'error', error: 'Connection lost. Fetch the log again.' } : current)
        retry = window.setTimeout(connect, 1000)
      }
    }
    connect()
    return () => {
      stopped = true
      window.clearTimeout(retry)
      socket.current?.close()
    }
  }, [])

  const nodes = snapshot?.nodes ?? []
  const connected = connection === 'Connected'
  const isOnline = (port: string) => nodes.some((node) => String(node.port) === port && node.online)

  function send(message: ClientMessage) {
    if (socket.current?.readyState !== WebSocket.OPEN) return false
    socket.current.send(JSON.stringify(message))
    return true
  }

  function fetchLog(before?: number) {
    if (send({ type: 'get-log', port: Number(logPort), before })) setLog({ status: 'pending' })
  }

  function deleteKey(key: string) {
    if (send({ type: 'delete', port: Number(readPort), key })) {
      setWrite({ text: `Deleting ${key} on :${readPort}…`, status: 'pending' })
    }
  }

  const canFetchLog = connected && isOnline(logPort) && log?.status !== 'pending'

  return (
    <main>
      <header><h1>Bedrock</h1><span role="status" className={connected ? 'ok' : 'warn'}>{connection}</span></header>
      <Cluster snapshot={snapshot} connected={connected} />

      <section>
        <details className="log-explorer">
          <summary>Log explorer</summary>
          <form onSubmit={(event) => { event.preventDefault(); fetchLog() }}>
            <label>Node <NodeSelect nodes={nodes} value={logPort} onChange={(value) => {
              setLogPort(value)
              if (log?.status !== 'pending') setLog(null)
            }} /></label>
            <button disabled={!canFetchLog}>Fetch log</button>
          </form>
          {log?.status === 'pending' && <p role="status">Loading log page…</p>}
          {log?.status === 'error' && <p role="status" className="error">{log.error}</p>}
          {log?.status === 'ready' && String(log.port) === logPort && (
            <LogOutput page={log.page} canFetch={canFetchLog} onOlder={fetchLog} />
          )}
        </details>
      </section>

      <div className="operations">
        <section>
          <h2>PUT /kv/&#123;key&#125;</h2>
          <form onSubmit={(event) => {
            event.preventDefault()
            if (send({ type: 'put', port: Number(port), key, value })) setWrite({ text: `Sending to :${port}…`, status: 'pending' })
          }}>
            <label>Node <NodeSelect nodes={nodes} value={port} onChange={setPort} /></label>
            <label>Key <input required maxLength={1024} value={key} onChange={(event) => setKey(event.target.value)} /></label>
            <label>Value <textarea rows={2} maxLength={1024 * 1024} value={value} onChange={(event) => setValue(event.target.value)} /></label>
            <button disabled={!connected || !isOnline(port) || !key.trim() || write?.status === 'pending'}>Send PUT</button>
          </form>
          <p role="status" className={write?.status}>{write?.text}</p>
          <dl>
            <dt>Committed</dt><dd>HTTP 204 means a majority saved the entry and the leader applied it. Followers may apply it later.</dd>
          </dl>
        </section>

        <section>
          <h2>Node-local KV explorer</h2>
          <form onSubmit={(event) => {
            event.preventDefault()
            if (send({ type: 'get-kv', port: Number(readPort) })) setRead({ status: 'pending' })
          }}>
            <label>Node <NodeSelect nodes={nodes} value={readPort} onChange={setReadPort} /></label>
            <button disabled={!connected || !isOnline(readPort) || read?.status === 'pending'}>GET /kv</button>
          </form>
          {read?.status === 'pending' && <p role="status">Loading node-local snapshot…</p>}
          {read?.status === 'error' && <p role="status" className="error">{read.error}</p>}
          {read?.status === 'ready' && <ValueTable read={read.snapshot} filter={filter} setFilter={setFilter}
            canDelete={connected && isOnline(String(read.snapshot.port)) && write?.status !== 'pending'} onDelete={deleteKey} />}
        </section>
      </div>

      <section>
        <h2>Observed events</h2>
        <p className="hint">Dashboard observations from polling and request results. Transitions between samples can be missed. Last 60 events.</p>
        {!events.length ? <p>No changes observed yet.</p> : (
          <div className="table-scroll events"><table>
            <thead><tr><th>Time</th><th>Source</th><th>Observation</th></tr></thead>
            <tbody>{events.map(({ at, source, text, tone, id }) => <tr key={id}>
              <td><Clock at={at} /></td><td>{source}</td><td className={tone}>{text}</td>
            </tr>)}</tbody>
          </table></div>
        )}
      </section>
      <p className="hint">Inspect a node’s <code>/node</code> endpoint for its commit index.</p>
    </main>
  )
}

function LogOutput({ page, canFetch, onOlder }: { page: LogPage; canFetch: boolean; onOlder: (before: number) => void }) {
  const first = page.entries[0]?.index
  const last = page.entries.at(-1)?.index
  if (first === undefined || last === undefined) return <p>No entries on this page.</p>

  return <>
    <p className="hint">#{first.toLocaleString()}–#{last.toLocaleString()} · Last index {page.lastIndex.toLocaleString()}</p>
    <div className="table-scroll log-output" tabIndex={0} role="region" aria-label="Fetched log entries">
      <table>
        <thead><tr><th>Index</th><th>Term</th><th>Operation</th><th>Key</th></tr></thead>
        <tbody>{page.entries.slice().reverse().map(({ index, term, op, key }) => <tr key={index}>
          <th scope="row">#{index.toLocaleString()}</th><td>{term}</td><td>{op}</td><td><code>{key}</code></td>
        </tr>)}</tbody>
      </table>
    </div>
    <button type="button" className="older-entries" disabled={!canFetch || first <= 1} onClick={() => onOlder(first)}>Older entries</button>
  </>
}

function ValueTable({ read, filter, setFilter, canDelete, onDelete }: {
  read: KVSnapshot
  filter: string
  setFilter: (filter: string) => void
  canDelete: boolean
  onDelete: (key: string) => void
}) {
  const entries = Object.entries(read.values)
  const matches = entries.filter(([key]) => key.includes(filter)).sort(([a], [b]) => a.localeCompare(b))
  return <>
    <p className="hint">:{read.port} snapshot at <Clock at={read.sampledAt} /> · {entries.length} keys</p>
    <label className="filter">Filter keys <input value={filter} onChange={(event) => setFilter(event.target.value)} /></label>
    {matches.length === 0 ? <p>{entries.length ? 'No matching keys.' : 'Store is empty.'}</p> : (
      <div className="table-scroll values"><table><thead><tr><th>Key</th><th>Value</th><th>Action</th></tr></thead>
        <tbody>{matches.map(([key, value]) => <tr key={key}><th scope="row"><code>{key}</code></th>
          <td><pre>{displayValue(value)}</pre></td><td><button type="button" disabled={!canDelete} onClick={() => onDelete(key)}>Delete</button></td></tr>)}</tbody>
      </table></div>
    )}
  </>
}
