# Bedrock dashboard

From the repository root, start the five local Bedrock nodes:

```sh
bash KV/run-instances.sh
```

In a second terminal, also from the repository root:

```sh
cd dashboard
npm ci
npm run dev
```

Open <http://127.0.0.1:5173>. The dashboard shows each node's role, term, reported leader, HTTP reachability, and latest local log index. Choose a node to inspect its local KV snapshot or send a PUT. Reads are node-local; followers can forward writes.

The Vite server hosts a WebSocket at `/cluster-socket`. It samples `/info` and `/log` about once per second and uses `/kv` on demand. The log comparison uses index, term, key, and value. A last-index gap is shown only if the two sampled logs agree through the end of the shorter log. The matrix shows the latest 12 indices; polling reads the full node logs because `/log` has no range or metadata-only query. Samples across nodes are not atomic. These in-memory endpoints are suited to small local clusters.

The default node ports are `8080`–`8084`. For a different range, pass the starting port to both processes, for example `bash KV/run-instances.sh 9000` and `BEDROCK_START_PORT=9000 npm run dev`. To preview the built dashboard, run `npm run build` followed by `npm run preview` (port `4173`); the preview server also hosts the WebSocket.

The React UI and Vite-side bridge share their WebSocket message types in `protocol.ts`. Run `npm run typecheck` for a standalone TypeScript check. `npm run build` also runs it before bundling.

## What the backend does not report

- **DELETE and per-key GET:** There is no DELETE route or replicated delete command. An exact per-key backend read would need a new route; the explorer can filter the existing node-local snapshot.
- **Commit and apply watermarks:** Writes are best-effort broadcasts, not quorum commits. The local log establishes a lower bound for applied writes because the store is updated before the entry is appended. There is no separate applied index.
- **Peer connectivity and replication progress:** Dashboard reachability only checks `/info`. An authoritative quorum view would need peer communication status; replication progress would need leader-side per-peer acknowledgement and index tracking. The log matrix compares observed snapshots instead.
- **Backend events:** The live feed records sampled role, term, reachability and log changes, plus dashboard request outcomes. An authoritative event stream would require instrumentation in the election and replication paths. Commit events are unavailable.
