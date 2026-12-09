import { useEffect, useRef, useState } from 'react'
import Cluster, { Clock, observeChanges } from './Cluster'
import type { Observation } from './Cluster'
import type { ClientMessage, ClusterNode, ClusterSnapshot, KVSnapshot, ServerMessage } from '../protocol'

type NodeSelectProps = { nodes: ClusterNode[]; value: string; onChange: (port: string) => void }
type ReadState = { status: 'pending' } | { status: 'error'; error: string } | { status: 'ready'; snapshot: KVSnapshot }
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
          const text = message.ok ? `Accepted · :${message.port} returned HTTP 204` : message.error
          setWrite({ text, status: message.ok ? 'ok' : 'error' })
          record([{ source: 'PUT', text, tone: message.ok ? 'ok' : 'error' }])
        } else if (message.type === 'kv-result') {
          if ('error' in message) {
            const error = `:${message.port} · ${message.error}`
            setRead({ status: 'error', error })
            record([{ source: 'GET', text: error, tone: 'error' }])
          } else {
            setRead({ status: 'ready', snapshot: message })
          }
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

  return (
    <main>
      <header><h1>Bedrock</h1><span role="status" className={connected ? 'ok' : 'warn'}>{connection}</span></header>
      <Cluster snapshot={snapshot} connected={connected} />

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
            <dt>Accepted</dt><dd>HTTP 204 from the target node; followers can forward writes.</dd>
            <dt>Replicated</dt><dd>Inspect matching entries in peer logs; the response has no replication acknowledgement.</dd>
            <dt>Applied</dt><dd>Inspect the value on each node. Updates are applied locally before they are logged.</dd>
            <dt>Committed</dt><dd>Unavailable: Bedrock does not quorum-commit writes.</dd>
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
          {read?.status === 'ready' && <ValueTable read={read.snapshot} filter={filter} setFilter={setFilter} />}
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
      <p className="hint">Unavailable in the backend: DELETE, commit index, peer connectivity and a backend event stream.</p>
    </main>
  )
}

function ValueTable({ read, filter, setFilter }: { read: KVSnapshot; filter: string; setFilter: (filter: string) => void }) {
  const entries = Object.entries(read.values)
  const matches = entries.filter(([key]) => key.includes(filter)).sort(([a], [b]) => a.localeCompare(b))
  return <>
    <p className="hint">:{read.port} snapshot at <Clock at={read.sampledAt} /> · {entries.length} keys</p>
    <label className="filter">Filter keys <input value={filter} onChange={(event) => setFilter(event.target.value)} /></label>
    {matches.length === 0 ? <p>{entries.length ? 'No matching keys.' : 'Store is empty.'}</p> : (
      <div className="table-scroll values"><table><thead><tr><th>Key</th><th>Value</th></tr></thead>
        <tbody>{matches.map(([key, value]) => <tr key={key}><th scope="row"><code>{key}</code></th>
          <td><pre>{displayValue(value)}</pre></td></tr>)}</tbody>
      </table></div>
    )}
  </>
}
