import http from 'k6/http'
import { check, sleep } from 'k6'
import exec from 'k6/execution'
import { Counter } from 'k6/metrics'

const keys = Number(__ENV.TARGET_KEYS || 1500)
const startPort = Number(__ENV.START_PORT || 8080)
const runID = __ENV.RUN_ID || 'bedrock-chaos'
const mode = __ENV.MODE || 'churn'

const successfulPuts = new Counter('successful_puts')
const failedPuts = new Counter('failed_puts')
const successfulDeletes = new Counter('successful_deletes')
const failedDeletes = new Counter('failed_deletes')

export const options = mode === 'populate'
  ? {
      scenarios: {
        populate: {
          executor: 'shared-iterations',
          vus: Number(__ENV.VUS || 20),
          iterations: keys,
          maxDuration: '10m',
        },
      },
    }
  : {
      scenarios: {
        churn: {
          executor: 'constant-vus',
          vus: Number(__ENV.VUS || 20),
          duration: __ENV.CHAOS_DURATION || '60s',
        },
      },
    }

function put(key, port) {
  const value = `value-${Math.random().toString(36).slice(2)}-${Date.now()}`
  const response = http.put(`http://127.0.0.1:${port}/kv/${encodeURIComponent(key)}`, value)
  const ok = check(response, { 'PUT committed (204)': (r) => r.status === 204 })
  ;(ok ? successfulPuts : failedPuts).add(1)
}

function remove(key, port) {
  const response = http.del(`http://127.0.0.1:${port}/kv/${encodeURIComponent(key)}`)
  const ok = check(response, { 'DELETE committed (204)': (r) => r.status === 204 })
  ;(ok ? successfulDeletes : failedDeletes).add(1)
}

export default function () {
  const port = startPort + ((__VU - 1) % 5)
  if (mode === 'populate') {
    put(`${runID}-${exec.scenario.iterationInTest}`, port)
    return
  }

  const key = `${runID}-${Math.floor(Math.random() * keys)}`
  if (Math.random() < 0.35) remove(key, port)
  else put(key, port)
  sleep(0.02)
}

export function handleSummary(data) {
  const count = (name) => data.metrics[name]?.values.count || 0
  const summary = {
    successful_puts: count('successful_puts'),
    failed_puts: count('failed_puts'),
    successful_deletes: count('successful_deletes'),
    failed_deletes: count('failed_deletes'),
  }
  const text = [
    `${mode} phase:`,
    `  successful PUT/appends: ${summary.successful_puts}`,
    `  failed PUTs: ${summary.failed_puts}`,
    `  successful DELETEs: ${summary.successful_deletes}`,
    `  failed DELETEs: ${summary.failed_deletes}`,
    '',
  ].join('\n')
  const output = { stdout: text }
  if (__ENV.SUMMARY_FILE) output[__ENV.SUMMARY_FILE] = JSON.stringify(summary)
  return output
}
