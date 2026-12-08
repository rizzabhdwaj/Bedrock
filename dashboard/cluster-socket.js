import { Buffer } from 'node:buffer'
import { WebSocket, WebSocketServer } from 'ws'
import { readValues, sampleCluster } from './cluster-state.js'

const MAX_VALUE_SIZE = 1024 * 1024

export function clusterSocket(startPort) {
  if (!Number.isInteger(startPort) || startPort < 1 || startPort > 65531) {
    throw new Error('BEDROCK_START_PORT must be an integer from 1 to 65531')
  }

  const ports = Array.from({ length: 5 }, (_, i) => startPort + i)
  const nodeURL = (port) => `http://127.0.0.1:${port}`

  function attach({ httpServer }) {
    if (!httpServer) return
    const sockets = new WebSocketServer({ noServer: true, maxPayload: 7 * MAX_VALUE_SIZE })
    let snapshot
    let polling = false

    function send(socket, message) {
      if (socket.readyState === WebSocket.OPEN) socket.send(message)
    }

    async function pollNodes() {
      if (polling || sockets.clients.size === 0) return
      polling = true
      try {
        snapshot = JSON.stringify(await sampleCluster(ports))
        for (const socket of sockets.clients) send(socket, snapshot)
      } finally {
        polling = false
      }
    }

    sockets.on('connection', (socket) => {
      socket.on('error', () => socket.terminate())
      if (snapshot && sockets.clients.size > 1) send(socket, snapshot)
      void pollNodes()

      let writing = false
      let reading = false
      socket.on('message', async (data, isBinary) => {
        let request
        try {
          request = isBinary ? null : JSON.parse(data.toString())
        } catch {
          // Invalid JSON follows the same path as an invalid request.
        }
        const { type, port, key, value } = request ?? {}
        if (type === 'get-kv' && ports.includes(port)) {
          if (reading) return
          reading = true
          try {
            const values = await readValues(port)
            send(socket, JSON.stringify({ type: 'kv-result', port, values, sampledAt: Date.now() }))
          } catch (error) {
            send(socket, JSON.stringify({ type: 'kv-result', port, error: error.message }))
          } finally {
            reading = false
          }
          return
        }
        const reply = (result) => send(socket, JSON.stringify({ type: 'write-result', ...result }))
        if (type !== 'put' || !ports.includes(port) || typeof key !== 'string' ||
            !key.trim() || key === '.' || key === '..' || Buffer.byteLength(key) > 1024 ||
            typeof value !== 'string' || Buffer.byteLength(value) > MAX_VALUE_SIZE) {
          reply({ ok: false, error: 'Choose a node and a valid key (up to 1 KiB). Values are limited to 1 MiB.' })
          return
        }
        if (writing) {
          reply({ ok: false, error: 'A write is already in progress.' })
          return
        }
        writing = true
        try {
          const response = await fetch(`${nodeURL(port)}/kv/${encodeURIComponent(key)}`, {
            method: 'PUT',
            body: value,
            redirect: 'error',
            signal: AbortSignal.timeout(2000),
          })
          reply(response.status === 204
            ? { ok: true, port }
            : { ok: false, error: `Node ${port} returned HTTP ${response.status}: ${(await response.text()).trim()}. Check node-local state before retrying.` })
        } catch {
          reply({ ok: false, error: `No response from node ${port}. The write may still have been applied.` })
        } finally {
          writing = false
          void pollNodes()
        }
      })
    })

    function upgrade(request, socket, head) {
      if (request.url !== '/cluster-socket') return
      const host = request.headers.host ?? ''
      if (!/^(127\.0\.0\.1|localhost)(:\d+)?$/.test(host) || request.headers.origin !== `http://${host}`) {
        socket.end('HTTP/1.1 403 Forbidden\r\nConnection: close\r\n\r\n')
        return
      }
      sockets.handleUpgrade(request, socket, head, (client) => sockets.emit('connection', client))
    }

    httpServer.on('upgrade', upgrade)
    const timer = setInterval(pollNodes, 1000)
    httpServer.once('close', () => {
      clearInterval(timer)
      httpServer.off('upgrade', upgrade)
      for (const socket of sockets.clients) socket.terminate()
      sockets.close()
    })
  }

  return { name: 'bedrock-cluster-socket', configureServer: attach, configurePreviewServer: attach }
}
