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

A connection can go away while its accepted work continues. The retained terminal limit is global. After a receipt expires, reusing its ID creates a new serial. Jobs move through queued, running, optional canceling, and succeeded, failed or canceled. Cancellation and artifact publication are settled under the same scheduler lock. The server returns a fault for an unavailable job rather than interpreting the same ID in another tenant.

### Tenant replacement (generations)

A tenant name can be replaced online while its work is still in flight. A `PUT /policy` document that omits a configured tenant **retires** that tenant's current generation instead of rejecting the update: its queued and running jobs keep scheduling and draining under the limits frozen at retirement, and the removal response and `POST /policy/preview` report the detached `retirements` (tenant, generation, waiting, running). A later `PUT /policy` that adds the same name back creates a fresh generation with its own job namespace.

Every work connection is bound to the generation returned by its `hello` (`generation` in the hello record, also shown per session in `/metrics?sessions=1`). The binding is fixed for the life of the connection:

- The old connection keeps `job`, `wait`, `list` and `cancel` on the old generation, including waiting for its leases to finish and downloading their artifacts. Replaying an existing old id with the same specification still returns the idempotent receipt.
- The old connection's `submit` of a **new** id is rejected with `tenant_retired`; the connection itself stays usable for reads and pings.
- A connection opened after the re-add binds to the new generation. It may reuse the same job ids with different work (they get new serials) but cannot see the old generation's jobs (`job_missing`).
- Every generation shares the node-wide `parallel` budget and the global serial, retained-terminal and artifact-store limits: running slots of both generations count toward the node cap, while active/queued caps of a retired generation use its frozen QoS. Other tenants and the operations/process endpoints keep working throughout.
- The operations plane defaults to the active generation for a name (and to the newest retired generation during the brief gap). Pin a lookup with `GET /jobs/{tenant}/{id}?generation=N` and the same query on `/artifact`; `/activity` lists active tenants in `tenants` and draining generations in `retired_tenants` (each view carries its `generation` and `retired` flag).

Interactive work applies deterministic SHA-256 rounds. Scan reduces a deterministic integer sequence to six 64-bit values. Render reads fixed-size windows from the instance input and writes their transformed contents. The effort field is rounds per unit for CPU work and bytes per block for render. Render blocks must be multiples of 64 bytes from 256 to 65536. The maximum artifact payload is 32 MiB.

## Operations

| Endpoint | Result |
| --- | --- |
| GET /health | Readiness, PID, identity and effective revision |
| GET /policy | Effective full config and revision |
| POST /policy/preview | Uses the same request as replacement, returns overages, parked queues, receipt expirations and the `retirements` (busy generations that removal would detach) for the present snapshot |
| PUT /policy | `{"expected":1,"config":{...}}` validates and atomically installs the full replacement, or returns current revision on a conflict. The response adds `retirements` for generations detached by this update |
| GET /activity | Active leases plus per-tenant and per-class counts, oldest waiting job and the current capacity constraint; `tenants` holds active generations and `retired_tenants` holds generations draining after removal |
| GET /metrics | Cumulative and 1–60 second job counters, latency buckets, connection counts and artifact bytes. Add `sessions=1` for connection identities (each session carries its bound tenant generation) |
| GET /process | Linux PID start ticks, CPU ticks, RSS, I/O, FD and context switch counters, plus cgroup v2 counters where available |
| GET /events | Cursor-based bounded history. Supports `after`, `limit` and optional `tenant`; reports lost global cursor positions. Records `tenant_retired` and `tenant_generation_added` lifecycle events with the generation id |
| GET /jobs/{tenant}/{id} | Job state for the active generation (or newest retired one while the name is absent); add `?generation=N` to pin a generation |
| GET /jobs/{tenant}/{id}/artifact | Successful artifact, with checksum ETag and byte size; accepts the same `?generation=N` pin |

Print the initial full configuration with `queuechisel defaults`. Weights compete on the estimated work charge at tenant and class levels. Active and queued caps apply independently at node, tenant and class levels. A decrease can leave existing execution above the new cap until those jobs return. A class with active cap zero can retain queued work until the cap increases. Removing a tenant with outstanding work retires its generation instead of conflicting: the old generation drains under its frozen limits and the same name can be re-added immediately as a new generation (see [Tenant replacement](#tenant-replacement-generations)). Time and operation counts reflect execution, while an accepted receipt only establishes admission.

Successful artifact files start with the 40-byte QCHA version 1 header. All integers are little-endian. The header contains the job's class, serial, unit count, effort, seed and payload byte count. The payload is followed by its raw 32-byte SHA-256; the receipt hashes the entire file. The store reserves bytes before a worker starts writing, seals the completed file and publishes it under the existing serial. Clean shutdown cancels pending and running jobs, stops new sessions and closes the instance input.

## Public verification

```sh
go test -count=1 ./...
go build -trimpath -o /tmp/queuechisel ./cmd/queuechisel
python3 -B scripts/smoke.py /tmp/queuechisel
python3 -B scripts/replace_check.py /tmp/queuechisel
```

`scripts/replace_check.py` drives the online tenant-replacement narrative: a busy tenant is removed and immediately re-added under the same name, and it verifies old-session drain/read rejection of new ids, new-generation id reuse and isolation, shared node-cap accounting across both generations, and continued work for other tenants.
