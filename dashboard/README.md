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

The Vite server hosts a WebSocket at `/cluster-socket`. It polls `/info` and `/log/page` about once per second and uses `/kv` on demand. The log gap compares the latest index with the observed leader; mismatch checks cover only entries shared by both sampled 12-entry tails. Samples across nodes are not atomic.

Open **Log explorer**, select a node, and click **Fetch log** for a scrollable page of recent entries. **Older entries** fetches the previous page. Pages show index, term, operation, and key without downloading values.

The default node ports are `8080`–`8084`. For a different range, pass the starting port to both processes, for example `bash KV/run-instances.sh 9000` and `BEDROCK_START_PORT=9000 npm run dev`. To preview the built dashboard, run `npm run build` followed by `npm run preview` (port `4173`); the preview server also hosts the WebSocket.

The React UI and Vite-side bridge share their WebSocket message types in `protocol.ts`. Run `npm run typecheck` for a standalone TypeScript check. `npm run build` also runs it before bundling.

## What the backend does not report

- **Per-key GET:** An exact per-key backend read would need a new route; the KV explorer can filter the existing node-local snapshot.
- **Commit and apply watermarks:** Writes are applied locally before replication and do not wait for quorum commits. There is no separate applied index.
- **Peer connectivity and replication progress:** Dashboard reachability only checks `/info`. The leader reports per-peer replication progress in `/node`, but the dashboard compares sampled log positions directly.
- **Backend events:** The live feed records sampled role, term, reachability and log changes, plus dashboard request outcomes. An authoritative event stream would require instrumentation in the election and replication paths. Commit events are unavailable.
