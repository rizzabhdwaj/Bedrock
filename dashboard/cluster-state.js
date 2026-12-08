import { createHash } from 'node:crypto'

const RECENT_ENTRIES = 12

async function readNode(port, path) {
  const response = await fetch(`http://127.0.0.1:${port}${path}`, {
    redirect: 'error', signal: AbortSignal.timeout(900),
  })
  if (!response.ok) throw new Error(`HTTP ${response.status}`)
  return response.json()
}

async function sampleNode(port) {
  let info
  try {
    info = await readNode(port, '/info')
  } catch (error) {
    return { port, online: false, error: error.message }
  }
  const node = { port, online: true, role: info.role, term: info.term, leader: info.leader_id }
  try {
    const log = await readNode(port, '/log')
    node.entries = log.map(({ index, term, command }) => ({
      index, term, key: command.key,
      digest: createHash('sha256').update(JSON.stringify([term, command.key, command.value])).digest('hex'),
    }))
  } catch (error) {
    node.logError = error.message
  }
  return node
}

export async function sampleCluster(ports) {
  const samples = await Promise.all(ports.map(sampleNode))
  const leaders = samples.filter(({ role }) => role === 'Leader')
  const leader = leaders.length === 1 && !samples.some((node) => node.term > leaders[0].term) ? leaders[0] : null
  const lastIndex = (entries) => entries?.length ? entries.at(-1).index : entries ? 0 : null
  const end = Math.max(0, ...samples.map(({ entries }) => lastIndex(entries) ?? 0))
  const first = Math.max(1, end - RECENT_ENTRIES + 1)
  const indices = Array.from({ length: end - first + 1 }, (_, i) => first + i)

  const nodes = samples.map(({ entries, ...node }) => {
    const lastLogIndex = lastIndex(entries)
    let comparison = null
    if (leader?.entries && entries) {
      const mismatch = entries.findIndex((entry, i) => i < leader.entries.length && entry.digest !== leader.entries[i].digest)
      comparison = mismatch >= 0 ? { divergentAt: entries[mismatch].index } : { indexGap: lastIndex(leader.entries) - lastLogIndex }
    }
    const cells = indices.map((index) => {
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

export function readValues(port) {
  return readNode(port, '/kv')
}
