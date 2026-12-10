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
cat >/tmp/group.json <<'JSON'
{"tenant":"studio","jobs":[
  {"id":"group-interactive","work":{"class":"interactive","units":2,"effort":256,"seed":66}},
  {"id":"group-scan","work":{"class":"scan","units":4,"effort":2048,"seed":73}},
  {"id":"group-render","work":{"class":"render","units":16,"effort":4096,"seed":50}}
]}
JSON
/tmp/queuechisel batch -tcp 127.0.0.1:7417 -plan /tmp/group.json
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
| batch | `jobs`: an ordered array of `{id, work}` groups (1–1024 items, mixed classes allowed). Admits the whole group atomically and returns `{revision, count, accepted, duplicates, receipts, jobs, ...}` with one receipt per item in request order. If any new item cannot fit the node/tenant/class queue or an existing ID carries different work, the whole request fails with `job_conflict`/`node_queue_full`/`tenant_queue_full`/`lane_queue_full` (the fault carries zero-based `index` and `job_id`) and creates no receipts, queue occupancy, serials or execution. IDs that already exist with the identical specification are idempotent replays: their original receipts (and serials) are returned with `duplicate: true` and consume no extra quota, so retrying the same group after a lost response is safe. The decide-and-commit runs under the scheduler lock, so concurrent connections and online policy replacements are adjudicated against the capacity actually available at group acceptance time |
| job | `id`. Returns the current receipt, including measured progress and the issuing revision when started |
| wait | `id`, `wait_ms` from 1 to 5000. Waits for terminal state or returns `wait_expired` |
| list | Optional `after` serial, `limit` up to 128, `class` and `state`; pages through retained jobs |
| cancel | `id`. A queued job ends immediately. A running job enters canceling and holds its execution slot until execution returns |

`queuechisel batch -tcp 127.0.0.1:7417 -plan group.json` submits a group file `{"tenant":"studio","jobs":[{"id":"...","work":{...}}]}` and prints the group reply; add `-wait` to wait for every receipt to finish. `scripts/batch_check.py /tmp/queuechisel` drives the atomicity, idempotent retry, concurrent-capacity and online-de-rate scenarios end to end.

A connection can go away while its accepted work continues. The retained terminal limit is global. After a receipt expires, reusing its ID creates a new serial. Jobs move through queued, running, optional canceling, and succeeded, failed or canceled. Cancellation and artifact publication are settled under the same scheduler lock. The server returns a fault for an unavailable job rather than interpreting the same ID in another tenant.

Interactive work applies deterministic SHA-256 rounds. Scan reduces a deterministic integer sequence to six 64-bit values. Render reads fixed-size windows from the instance input and writes their transformed contents. The effort field is rounds per unit for CPU work and bytes per block for render. Render blocks must be multiples of 64 bytes from 256 to 65536. The maximum artifact payload is 32 MiB.

## Operations

| Endpoint | Result |
| --- | --- |
| GET /health | Readiness, PID, identity and effective revision |
| GET /policy | Effective full config and revision |
| POST /policy/preview | Uses the same request as replacement, returns overages, parked queues and receipt expirations for the present snapshot |
| PUT /policy | `{"expected":1,"config":{...}}` validates and atomically installs the full replacement, or returns current revision on a conflict |
| GET /activity | Active leases plus per-tenant and per-class counts, oldest waiting job and the current capacity constraint |
| GET /metrics | Cumulative and 1–60 second job counters, latency buckets, connection counts and artifact bytes. Add `sessions=1` for connection identities |
| GET /process | Linux PID start ticks, CPU ticks, RSS, I/O, FD and context switch counters, plus cgroup v2 counters where available |
| GET /events | Cursor-based bounded history. Supports `after`, `limit` and optional `tenant`; reports lost global cursor positions |
| GET /jobs/{tenant}/{id} | Job state |
| GET /jobs/{tenant}/{id}/artifact | Successful artifact, with checksum ETag and byte size |

Print the initial full configuration with `queuechisel defaults`. Weights compete on the estimated work charge at tenant and class levels. Active and queued caps apply independently at node, tenant and class levels. A decrease can leave existing execution above the new cap until those jobs return. A class with active cap zero can retain queued work until the cap increases. Removing a tenant with outstanding work returns a conflict. Time and operation counts reflect execution, while an accepted receipt only establishes admission.

Successful artifact files start with the 40-byte QCHA version 1 header. All integers are little-endian. The header contains the job's class, serial, unit count, effort, seed and payload byte count. The payload is followed by its raw 32-byte SHA-256; the receipt hashes the entire file. The store reserves bytes before a worker starts writing, seals the completed file and publishes it under the existing serial. Clean shutdown cancels pending and running jobs, stops new sessions and closes the instance input.

## Public verification

```sh
go test -count=1 ./...
go build -trimpath -o /tmp/queuechisel ./cmd/queuechisel
python3 -B scripts/smoke.py /tmp/queuechisel
```
