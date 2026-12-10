# QueueChisel

QueueChisel is a local compute node for deterministic, synthetic jobs. A work connection submits, waits and keeps its identity during policy changes. The operations listener reports queue eligibility, active leases, job completions and actual process resource consumption.

## Run

```sh
go build -o /tmp/queuechisel ./cmd/queuechisel
/tmp/queuechisel serve -tcp 127.0.0.1:7417 -http 127.0.0.1:7418 -data ./var
```

The startup line gives the PID, instance, work endpoint, operations endpoint and instance data directory. Port 0 assigns an ephemeral port. Both listeners require a numeric loopback address. The instance directory starts empty and contains an immutable, deterministic render input plus any published artifacts. Job state, policy changes and metrics belong to the current process. A restarted process uses the startup policy and creates a fresh instance directory.

```sh
/tmp/queuechisel run -id preview-1 -tenant studio -class interactive -units 4 -effort 1024
/tmp/queuechisel run -id scan-1 -tenant archive -class scan -units 64 -effort 512
/tmp/queuechisel run -id media-1 -tenant studio -class render -units 16 -effort 4096
/tmp/queuechisel load -plan fixtures/mixed.json
/tmp/queuechisel watch -tenant studio -duration 3s -interval 40ms > before.json
/tmp/queuechisel watch -tenant studio -duration 3s -interval 40ms > after.json
/tmp/queuechisel compare before.json after.json
```

Run the load and watch commands concurrently when measuring contention. Change the load plan's prefix on each repeated run. A new watch command opens its own session, and the capture records that session ID. Use a single client connection across the policy update when checking continuity. `run` independently checks the downloaded artifact against its receipt. `inspect PATH` verifies the local artifact envelope and checksums.

## Work connection

Send one UTF-8 JSON object per newline, with a positive request sequence. The first request is `{"seq":1,"op":"hello","tenant":"studio"}`. Subsequent requests omit the tenant. Requests are handled in connection order. Job identity is scoped to the bound tenant.

| Operation | Fields and result |
| --- | --- |
| ping | Returns the session ID, effective configuration revision and server time |
| submit | `id`, `work` with class, units, effort and seed. Returns an acceptance or an idempotent receipt for the same specification |
| job | `id`. Returns the current receipt, including measured progress and the issuing revision when started |
| wait | `id`, `wait_ms` from 1 to 5000. Waits for terminal state or returns `wait_expired` |
| list | Optional `after` serial, `limit` up to 128, `class` and `state`; pages through retained jobs |
| cancel | `id`. A queued job ends immediately. A running job enters canceling and holds its execution slot until execution returns |
| drain | Optional `drain_ms`/`deadline_ms` (default 5000). Arms the same node-wide deadline drain as `POST /drain`; returns the initial drain state. Prefer the operations endpoint for operator use |

A connection can go away while its accepted work continues. The retained terminal limit is global. After a receipt expires, reusing its ID creates a new serial. Jobs move through queued, running, optional canceling, and succeeded, failed or canceled. Cancellation and artifact publication are settled under the same scheduler lock. The server returns a fault for an unavailable job rather than interpreting the same ID in another tenant.

Interactive work applies deterministic SHA-256 rounds. Scan reduces a deterministic integer sequence to six 64-bit values. Render reads fixed-size windows from the instance input and writes their transformed contents. The effort field is rounds per unit for CPU work and bytes per block for render. Render blocks must be multiples of 64 bytes from 256 to 65536. The maximum artifact payload is 32 MiB.

## Operations

| Endpoint | Result |
| --- | --- |
| GET /health | Readiness, PID, identity and effective revision (plus the active drain state) |
| GET /policy | Effective full config and revision |
| POST /policy/preview | Uses the same request as replacement, returns overages, parked queues and receipt expirations for the present snapshot |
| PUT /policy | `{"expected":1,"config":{...}}` validates and atomically installs the full replacement, or returns current revision on a conflict |
| POST /drain | Arms an online deadline drain; accepts `{"deadline_ms":3000}` (also `drain_ms`/`timeout_ms`, a Go duration or RFC3339 `deadline`) and optional `linger_ms`; returns the drain state |
| GET /drain | Current drain state: phase (`grace`, `finalizing`, `complete`), deadline and canceled/forced counts |
| GET /activity | Active leases plus per-tenant and per-class counts, oldest waiting job and the current capacity constraint; includes the drain state |
| GET /metrics | Cumulative and 1–60 second job counters, latency buckets, connection counts and artifact bytes. Add `sessions=1` for connection identities |
| GET /process | Linux PID start ticks, CPU ticks, RSS, I/O, FD and context switch counters, plus cgroup v2 counters where available |
| GET /events | Cursor-based bounded history. Supports `after`, `limit` and optional `tenant`; reports lost global cursor positions |
| GET /jobs/{tenant}/{id} | Job state |
| GET /jobs/{tenant}/{id}/artifact | Successful artifact, with checksum ETag and byte size |

Print the initial full configuration with `queuechisel defaults`. Weights compete on the estimated work charge at tenant and class levels. Active and queued caps apply independently at node, tenant and class levels. A decrease can leave existing execution above the new cap until those jobs return. A class with active cap zero can retain queued work until the cap increases. Removing a tenant with outstanding work returns a conflict. Time and operation counts reflect execution, while an accepted receipt only establishes admission.

Successful artifact files start with the 40-byte QCHA version 1 header. All integers are little-endian. The header contains the job's class, serial, unit count, effort, seed and payload byte count. The payload is followed by its raw 32-byte SHA-256; the receipt hashes the entire file. The store reserves bytes before a worker starts writing, seals the completed file and publishes it under the existing serial. A plain signal shutdown (`serve` without `-drain`) cancels pending and running jobs, stops new sessions and closes the instance input.

## Deadline draining

A node can enter a bounded drain while it is live, without dropping in-flight results:

```sh
/tmp/queuechisel drain -http http://127.0.0.1:7418 -deadline 5s -linger 500ms
curl -s -X POST http://127.0.0.1:7418/drain -d '{"deadline_ms":5000}'
```

`POST /drain` accepts a deadline of 1ms–10m as `deadline_ms` (or the aliases `drain_ms`, `timeout_ms` and `grace_ms`), a Go duration or an RFC3339 `deadline`/`deadline_at`; an omitted deadline defaults to 5s. `linger_ms` (default 500ms, 0 disables) keeps listeners and existing work connections open for a short observation window after settlement. The response and `GET /drain` report the phase, absolute deadline and counts. Arming a drain is idempotent.

The drain sequence is:

1. Admission closes atomically: new submits fail with `draining` (HTTP 503), policy replacement is refused and new work sessions are rejected with `draining`. Connections already bound keep working.
2. Every queued job that has not received a workstation is removed and settled immediately as `canceled` with `reason:"drain_queued"`; its old connection can read the terminal receipt with `job`/`wait` and `list`.
3. Leases already granted are **not** canceled. Jobs that finish before the deadline settle `succeeded`, publish their artifact under the original serial and remain readable on the old connection and through `/jobs/{tenant}/{id}/artifact`.
4. At the deadline, every lease still active is moved to `canceling` and its execution context is canceled; workers return promptly and the jobs settle `canceled` with `reason:"drain_deadline"`. Any unsealed staging file is aborted and removed, so no `.pending-*` or unpublished `.qca` partial artifact remains.
5. Once every worker has returned and all jobs are terminal (`phase:"complete"`), the node waits the linger window for clients to observe final states, then closes the work and operations listeners, shuts down HTTP and the artifact store and the process exits 0.

The `drain` CLI posts the request, follows `GET /drain` to `complete`, waits for the node process to close and prints the final drain status (`-wait=false` returns the acknowledgement immediately). Starting `serve -drain 5s` makes SIGINT/SIGTERM arm the same deadline drain instead of the immediate signal shutdown. Drain transitions are recorded as `drain_started`, `drain_deadline` and `drain_complete` events on `GET /events`, and the current drain is embedded in `/health`, `/activity` and `/metrics` queue snapshots.

## Public verification

```sh
go test -count=1 ./...
go build -trimpath -o /tmp/queuechisel ./cmd/queuechisel
python3 -B scripts/smoke.py /tmp/queuechisel
python3 -B scripts/drain_smoke.py /tmp/queuechisel
```

`scripts/drain_smoke.py` exercises the deadline drain end to end: queued jobs reach `canceled` via the old connections, a grace-window lease keeps its result and artifact, the deadline kills the long lease with no partial files, the node exits 0, early completion closes ahead of the deadline, and the `drain` CLI drives the same flow.
