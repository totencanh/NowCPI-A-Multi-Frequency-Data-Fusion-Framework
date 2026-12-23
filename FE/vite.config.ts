import { defineConfig, type Plugin } from 'vite'
import react from '@vitejs/plugin-react'
import { execFile } from 'node:child_process'
import path from 'node:path'

function trinoGoldBridgePlugin(): Plugin {
  return {
    name: 'nowcpi-trino-gold-bridge',
    configureServer(server) {
      const scriptPath = path.resolve(__dirname, 'scripts/sync_from_trino_gold.py')

      // Live query: reads delta.gold.* directly from Trino on every page load / refresh (no file write)
      server.middlewares.use('/api/gold/live', (_req, res) => {
        execFile(
          'python',
          [scriptPath, '--stdout'],
          { timeout: 60000, maxBuffer: 25 * 1024 * 1024 },
          (err, stdout, stderr) => {
            res.setHeader('Content-Type', 'application/json; charset=utf-8')
            if (err) {
              res.statusCode = 503
              res.end(
                JSON.stringify({
                  ok: false,
                  error: stderr.trim() || err.message,
                  hint: 'Hãy bật Docker Desktop và chạy: docker compose up -d minio hive-metastore trino',
                }),
              )
              return
            }
            res.statusCode = 200
            res.end(stdout)
          },
        )
      })

      // Optional snapshot write: persists latest Gold query into FE/src/data/*.json for offline builds
      server.middlewares.use('/api/gold/sync', (_req, res) => {
        execFile('python', [scriptPath], { timeout: 60000 }, (err, stdout, stderr) => {
          res.setHeader('Content-Type', 'application/json; charset=utf-8')
          if (err) {
            res.statusCode = 503
            res.end(
              JSON.stringify({
                ok: false,
                error: stderr.trim() || err.message,
                hint: 'Hãy bật Docker Desktop và chạy: docker compose up -d minio hive-metastore trino',
              }),
            )
            return
          }
          res.statusCode = 200
          res.end(JSON.stringify({ ok: true, message: stdout.trim() }))
        })
      })
    },
  }
}

export default defineConfig({
  plugins: [react(), trinoGoldBridgePlugin()],
  server: {
    port: 5173,
    host: '127.0.0.1',
  },
})
