import process from 'node:process'
import react from '@vitejs/plugin-react'
import { defineConfig } from 'vite'
import { clusterSocket } from './cluster-socket.ts'

// https://vite.dev/config/
export default defineConfig({
  plugins: [react(), clusterSocket(Number(process.env.BEDROCK_START_PORT ?? 8080))],
  server: { host: '127.0.0.1', port: 5173, strictPort: true },
  preview: { host: '127.0.0.1', strictPort: true },
})
