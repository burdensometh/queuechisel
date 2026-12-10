# QueueChisel

QueueChisel is a local compute node for deterministic, synthetic jobs. A work connection submits, waits and keeps its identity during policy changes. The operations listener reports queue eligibility, active leases, job completions and actual process resource consumption.

## Run

```sh
go build -o /tmp/queuechisel ./cmd/queuechisel
/tmp/queuechisel serve -tcp 127.0.0.1:7417 -http 127.0.0.1:7418 -data ./var
```

The startup line gives the PID, instance, work endpoint, operations endpoint and instance data directory. Port 0 assigns an ephemeral port. Both listeners require a numeric loopback address. The instance directory starts empty and contains the immutable, deterministic generation-1 render input (`render.input`, plus a private `inputs/` directory for later generations) and any published artifacts. Job state, policy changes and metrics belong to the current process. A restarted process uses the startup policy and creates a fresh instance directory; `-render-input PATH` instead installs a prepared file as generation 1.

The render input can be replaced online without restarting (see [Render-input generations](#render-input-generations)).

```sh
/tmp/queuechisel run -id preview-1 -tenant studio -class interactive -units 4 -effort 1024
/tmp/queuechisel run -id scan-1 -tenant archive -class scan -units 64 -effort 512
/tmp/queuechisel run -id media-1 -tenant studio -class render -units 16 -effort 4096
/tmp/queuechisel load -plan fixtures/mixed.json
/tmp/queuechisel watch -tenant studio -duration 3s -interval 40ms > before.json
/tmp/queuechisel watch -tenant studio -duration 3s -interval 40ms > after.json
/tmp/queuechisel compare before.json after.json
/tmp/queuechisel input -http http://127.0.0.1:7418
/tmp/queuechisel input -http http://127.0.0.1:7418 -path ./new-render.input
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
| input_status | Returns the current and retained render-input generations |
| input | No `path` returns the current generations; with `path` (and optional `expected_generation`) replaces the render input exactly like `PUT /render-input` |
| replace_input | `path` plus optional `expected_generation`; same replacement as `input` with a path |

A connection can go away while its accepted work continues. The retained terminal limit is global. After a receipt expires, reusing its ID creates a new serial. Jobs move through queued, running, optional canceling, and succeeded, failed or canceled. Cancellation and artifact publication are settled under the same scheduler lock. The server returns a fault for an unavailable job rather than interpreting the same ID in another tenant.

Interactive work applies deterministic SHA-256 rounds. Scan reduces a deterministic integer sequence to six 64-bit values. Render reads fixed-size windows from the render-input generation pinned at acceptance and writes their transformed contents. The effort field is rounds per unit for CPU work and bytes per block for render. Render blocks must be multiples of 64 bytes from 256 to 65536. The maximum artifact payload is 32 MiB.

Every render receipt carries `input` (`generation`, `size`, `sha256`), with the same identity duplicated as `input_generation`, `input_revision`, `input_sha256`, `input_size` and `render_input`; the job's `artifact` record carries `input` and `input_sha256` too. Interactive and scan jobs carry no input identity. The QCHA envelope itself stays the version-1 40-byte header so existing `inspect` and checksum tooling keep working; the input content is cryptographically bound to the artifact because the render payload is a deterministic transform of exactly the pinned bytes, and the payload SHA-256 is stored in the trailer.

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
| GET /jobs/{tenant}/{id}/artifact | Successful artifact, with checksum ETag and byte size. Render artifacts also carry `X-QC-Input-Generation`, `X-QC-Input-SHA256` and `X-QC-Input-Size` headers naming the pinned input |
| GET /render-input | Current and all retained render-input generations (`generation`, `size`, `sha256`; the current identity is also flattened onto the response) |
| PUT /render-input | `{"path":"/abs/candidate"}` (also accepts `POST`, the aliases `/input`, `/inputs`, `/render/input`, `/input/render`, `/render_input`, `/input/replace`, field aliases `file`/`source`/`filename`, and raw `application/octet-stream` body). Fully reads and hashes the candidate and atomically installs it as the next generation; `expected_generation` gives an optimistic guard. An unreadable or non-regular candidate returns `400 invalid_input` (or `409 stale_input`) without changing the current generation |

Print the initial full configuration with `queuechisel defaults`. Weights compete on the estimated work charge at tenant and class levels. Active and queued caps apply independently at node, tenant and class levels. A decrease can leave existing execution above the new cap until those jobs return. A class with active cap zero can retain queued work until the cap increases. Removing a tenant with outstanding work returns a conflict. Time and operation counts reflect execution, while an accepted receipt only establishes admission.

Successful artifact files start with the 40-byte QCHA version 1 header. All integers are little-endian. The header contains the job's class, serial, unit count, effort, seed and payload byte count. The payload is followed by its raw 32-byte SHA-256; the receipt hashes the entire file. The store reserves bytes before a worker starts writing, seals the completed file and publishes it under the existing serial. Clean shutdown cancels pending and running jobs, stops new sessions and closes the instance input.

## Render-input generations

The node keeps every installed render input as an immutable, content-addressed generation. Generation 1 is the deterministic 4 MiB startup input (or the file passed with `-render-input`). A replacement is ingested by streaming the whole candidate through a SHA-256 hasher into a private file inside the instance directory, syncing it and only then atomically publishing it as the next generation; the candidate path is never read in place by workers, so later changes or deletions of the source file cannot affect accepted jobs.

Acceptance pins the current generation to each render job: jobs accepted before a switch — including jobs still queued — keep reading the old generation through their retained open source handle, while jobs accepted after the switch read the new one. Old generations stay open for the whole process lifetime and are closed at shutdown. A candidate that cannot be opened, is not a regular file, or fails a full read rejects the switch with `invalid_input`; the current generation, queued and running render jobs on older generations, and interactive/scan work are unaffected. A stale `expected_generation` returns `409 stale_input`.

The `queuechisel input` CLI is a thin client for `GET/PUT /render-input`; it prints the same JSON view. `GET /metrics` reports the current generation under `artifacts.input_generation`, `artifacts.input_sha256` and `artifacts.input_bytes`, and `GET /events` records `input_replaced` / `input_replace_failed` events with `input_generation`.

## Public verification

```sh
go test -count=1 ./...
go build -trimpath -o /tmp/queuechisel ./cmd/queuechisel
python3 -B scripts/smoke.py /tmp/queuechisel
python3 -B scripts/verify_input_switch.py /tmp/queuechisel
```

`scripts/verify_input_switch.py` starts an isolated process on ephemeral ports, parks the studio render lane, switches through failed candidates, the HTTP path API, the CLI and raw uploads, then drains the pinned queue and recomputes every render payload from the exact generation bytes its receipt names.
