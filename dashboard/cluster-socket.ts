import { Buffer } from 'node:buffer'
import type { IncomingMessage } from 'node:http'
import type { Duplex } from 'node:stream'
import type { Plugin, PreviewServer, ViteDevServer } from 'vite'
import { WebSocket, WebSocketServer } from 'ws'
import { errorMessage, readLog, readValues, sampleCluster } from './cluster-state.ts'
import { renderClusterMetrics, type ClusterMetricsSample } from './cluster-metrics.ts'
import type { ServerMessage, WriteReply } from './protocol.ts'

const MAX_VALUE_SIZE = 1024 * 1024

export function clusterSocket(startPort: number): Plugin {
  if (!Number.isInteger(startPort) || startPort < 1 || startPort > 65531) {
    throw new Error('BEDROCK_START_PORT must be an integer from 1 to 65531')
  }

  const ports = Array.from({ length: 5 }, (_, i) => startPort + i)
  const nodeURL = (port: number) => `http://127.0.0.1:${port}`

  function attach({ httpServer, middlewares }: ViteDevServer | PreviewServer) {
    if (!httpServer) return
    const sockets = new WebSocketServer({ noServer: true, maxPayload: 7 * MAX_VALUE_SIZE })
    let snapshot: ServerMessage | undefined
    let metricSample: ClusterMetricsSample | undefined
    let polling = false

    function send(socket: WebSocket, message: ServerMessage) {
      if (socket.readyState === WebSocket.OPEN) socket.send(JSON.stringify(message))
    }

    async function pollNodes() {
      if (polling) return
      polling = true
      try {
        const sample = await sampleCluster(ports)
        snapshot = sample.snapshot
        metricSample = { nodes: sample.snapshot.nodes, leaderId: sample.leaderId, followerLag: sample.followerLag }
        for (const socket of sockets.clients) send(socket, sample.snapshot)
      } finally {
        polling = false
      }
    }

    middlewares.use((request, response, next) => {
      if (request.url?.split('?', 1)[0] !== '/metrics') return next()
      if (request.method !== 'GET') {
        response.statusCode = 405
        response.setHeader('Allow', 'GET')
        response.end()
        return
      }
      response.statusCode = 200
      response.setHeader('Content-Type', 'text/plain; version=0.0.4; charset=utf-8')
      response.end(renderClusterMetrics(ports, metricSample))
    })

    sockets.on('connection', (socket) => {
      socket.on('error', () => socket.terminate())
      if (snapshot && sockets.clients.size > 1) send(socket, snapshot)
      void pollNodes()

      let writing = false
      let reading = false
      let readingLog = false
      socket.on('message', async (data, isBinary) => {
        let request: unknown
        try {
          request = isBinary ? null : JSON.parse(data.toString())
        } catch {
          // Invalid JSON follows the same path as an invalid request.
        }
        const { type, port, key, value, before } = typeof request === 'object' && request !== null
          ? request as Record<string, unknown> : {}
        if (type === 'get-kv' && typeof port === 'number' && ports.includes(port)) {
          if (reading) return
          reading = true
          try {
            const values = await readValues(port)
            send(socket, { type: 'kv-result', port, values, sampledAt: Date.now() })
          } catch (error) {
            send(socket, { type: 'kv-result', port, error: errorMessage(error) })
          } finally {
            reading = false
          }
          return
        }
        if (type === 'get-log' && typeof port === 'number' && ports.includes(port)) {
          if (readingLog) return
          if (before !== undefined && (typeof before !== 'number' || !Number.isSafeInteger(before) || before < 1)) {
            send(socket, { type: 'log-result', port, error: 'Invalid log index' })
            return
          }
          readingLog = true
          try {
            send(socket, { type: 'log-result', port, ...await readLog(port, before) })
          } catch (error) {
            send(socket, { type: 'log-result', port, error: errorMessage(error) })
          } finally {
            readingLog = false
          }
          return
        }
        const operation = type === 'delete' ? 'DELETE' : 'PUT'
        const reply = (result: WriteReply) => {
          if (result.ok) send(socket, { type: 'write-result', operation, ok: true, port: result.port })
          else send(socket, { type: 'write-result', operation, ok: false, error: result.error })
        }
        if ((type !== 'put' && type !== 'delete') || typeof port !== 'number' || !ports.includes(port) || typeof key !== 'string' ||
            !key.trim() || key === '.' || key === '..' || Buffer.byteLength(key) > 1024 ||
            (type === 'put' && (typeof value !== 'string' || Buffer.byteLength(value) > MAX_VALUE_SIZE))) {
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
            method: type === 'delete' ? 'DELETE' : 'PUT',
            body: type === 'put' ? value as string : undefined,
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

    function upgrade(request: IncomingMessage, socket: Duplex, head: Buffer) {
      if (request.url !== '/cluster-socket') return
      const host = request.headers.host ?? ''
      if (!/^(127\.0\.0\.1|localhost)(:\d+)?$/.test(host) || request.headers.origin !== `http://${host}`) {
        socket.end('HTTP/1.1 403 Forbidden\r\nConnection: close\r\n\r\n')
        return
      }
      sockets.handleUpgrade(request, socket, head, (client) => sockets.emit('connection', client))
    }

    httpServer.on('upgrade', upgrade)
    void pollNodes()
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
