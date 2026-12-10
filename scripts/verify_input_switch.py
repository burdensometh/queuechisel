"""End-to-end verification for online render-input replacement.

Checks the X09 contract against a fresh QueueChisel process:

* generations are immutable, content-hashed and reported by the operations API;
* render jobs accepted before a switch (including jobs still queued) finish
  against the original generation, proven by recomputing the deterministic
  render payload from the exact input bytes;
* jobs accepted after a switch use the new generation, across HTTP path
  replacement, the `queuechisel input` CLI and raw upload;
* receipts, job records, artifact download headers and `inspect` all name the
  generation actually used;
* an unreadable / invalid candidate is rejected with no swap and the previous
  generation plus interactive and scan work keep running.

Usage: python3 -B scripts/verify_input_switch.py /tmp/queuechisel
"""

import copy
import hashlib
import json
import os
import pathlib
import socket
import struct
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request

MASK64 = (1 << 64) - 1
STEP = 0x9E3779B97F4A7C15
TERMINAL = {"succeeded", "failed", "canceled"}


# ---------------------------------------------------------------------------
# Deterministic reference implementations (mirror internal/work + artifact).
# ---------------------------------------------------------------------------

def rotl64(x, k):
    return ((x << k) | (x >> (64 - k))) & MASK64


def build_gen1_input():
    """Mirror artifact.fillInput (the 4 MiB startup render input)."""
    state = 0x823D15C281C24BD9
    out = bytearray()
    buf = bytearray(16 << 10)
    for _ in range((4 << 20) // len(buf)):
        for i in range(0, len(buf), 8):
            state = (state + STEP) & MASK64
            x = rotl64(state, 19) ^ state
            struct.pack_into("<Q", buf, i, x & MASK64)
        out += buf
    return bytes(out)


def patterned_input(seed, size):
    """A distinct, deterministic candidate content."""
    state = seed & MASK64
    out = bytearray()
    while len(out) < size:
        state = (state + STEP) & MASK64
        word = rotl64(state, 23) ^ (state * 0xBF58476D1CE4E5B9 & MASK64)
        out += struct.pack("<Q", word & MASK64)
    return bytes(out[:size])


def sample_at(seed, i):
    x = (seed + STEP * (i + 1)) & MASK64
    x = ((x ^ (x >> 30)) * 0xBF58476D1CE4E5B9) & MASK64
    x = ((x ^ (x >> 27)) * 0x94D049BB133111EB) & MASK64
    return x ^ (x >> 31)


def render_payload(input_bytes, spec):
    """Mirror work.runRender + mask exactly."""
    block_size = spec["effort"]
    units = spec["units"]
    seed = spec["seed"]
    windows = len(input_bytes) // block_size
    assert windows > 0
    result = bytearray()
    for unit in range(units):
        index = (seed % windows + unit % windows) % windows
        at = index * block_size
        block = bytearray(input_bytes[at:at + block_size])
        state = seed ^ ((unit * STEP) & MASK64)
        for i in range(0, block_size, 8):
            state = (state + STEP) & MASK64
            word = sample_at(state, unit)
            value = struct.unpack_from("<Q", block, i)[0]
            struct.pack_into("<Q", block, i, value ^ word)
        result += block
    return bytes(result)


# ---------------------------------------------------------------------------
# Minimal JSON-over-newline work client (same protocol as scripts/smoke.py).
# ---------------------------------------------------------------------------

class Client:
    def __init__(self, address, tenant):
        host, port = address.rsplit(":", 1)
        self.socket = socket.create_connection((host, int(port)), timeout=8)
        self.input = self.socket.makefile("rb")
        self.sequence = 0
        self.session = self.ok("hello", tenant=tenant)

    def request(self, op, **fields):
        self.sequence += 1
        body = {"seq": self.sequence, "op": op, **fields}
        self.socket.sendall(json.dumps(body).encode() + b"\n")
        response = json.loads(self.input.readline())
        assert response["seq"] == self.sequence, response
        return response

    def ok(self, op, **fields):
        result = self.request(op, **fields)
        assert result["ok"], result
        return result["data"]

    def close(self):
        try:
            self.input.close()
            self.socket.close()
        except OSError:
            pass

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()


def api(address, endpoint, method="GET", data=None, headers=None, raw=False):
    body = None
    req_headers = dict(headers or {})
    if data is not None and not raw:
        body = json.dumps(data).encode()
        req_headers.setdefault("Content-Type", "application/json")
    elif raw:
        body = data
    request = urllib.request.Request(address + endpoint, data=body, method=method,
                                     headers=req_headers)
    try:
        with urllib.request.urlopen(request, timeout=60) as response:
            payload = response.read()
            if response.headers.get_content_type() == "application/json":
                return json.loads(payload)
            return payload
    except urllib.error.HTTPError as exc:
        payload = exc.read()
        try:
            parsed = json.loads(payload)
        except Exception:
            parsed = {"raw": payload.decode(errors="replace")}
        raise AssertionError(f"{method} {endpoint} -> HTTP {exc.code}: {parsed}") from exc


def api_status(address, endpoint, method="GET", data=None):
    """Like api() but returns (status, parsed_json_or_None)."""
    body = json.dumps(data).encode() if data is not None else None
    request = urllib.request.Request(address + endpoint, data=body, method=method,
                                     headers={"Content-Type": "application/json"} if body else {})
    try:
        with urllib.request.urlopen(request, timeout=60) as response:
            payload = response.read()
            return response.status, json.loads(payload)
    except urllib.error.HTTPError as exc:
        payload = exc.read()
        try:
            return exc.code, json.loads(payload)
        except Exception:
            return exc.code, None


def download_artifact(address, tenant, ident):
    request = urllib.request.Request(f"{address}/jobs/{tenant}/{ident}/artifact")
    with urllib.request.urlopen(request, timeout=60) as response:
        return response.read(), dict(response.headers.items())


def wait_terminal(client, ident, timeout=90):
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        reply = client.request("wait", id=ident, wait_ms=2000)
        if reply.get("ok"):
            job = reply["data"]
            if job["state"] in TERMINAL:
                return job
            last = job
        else:
            assert reply["error"]["code"] == "wait_expired", reply
            last = reply
        time.sleep(0.01)
    raise AssertionError(f"job {ident} did not finish: {last}")


def verify_render_artifact(address, tenant, ident, job, input_bytes, expected_gen):
    spec = job["spec"]
    payload_len = spec["units"] * spec["effort"]
    artifact, headers = download_artifact(address, tenant, ident)
    assert len(artifact) == job["artifact"]["size"] == 40 + payload_len + 32, (
        len(artifact), job["artifact"])
    assert hashlib.sha256(artifact).hexdigest() == job["artifact"]["sha256"]
    assert artifact[:5] == b"QCHA\x01" and artifact[5] == 3
    payload = artifact[40:40 + payload_len]
    assert hashlib.sha256(payload).digest() == artifact[40 + payload_len:], "payload trailer mismatch"
    expected_payload = render_payload(input_bytes, spec)
    assert payload == expected_payload, (
        f"render output for {ident} does not match its pinned input generation {expected_gen}")
    input_sha = hashlib.sha256(input_bytes).hexdigest()
    assert headers.get("X-Qc-Input-Generation") == str(expected_gen), headers
    assert headers.get("X-Qc-Input-Sha256") == input_sha, headers
    assert headers.get("X-Qc-Input-Size") == str(len(input_bytes)), headers
    # The operations job record carries the same pin on every surface.
    http_job = api(address, f"/jobs/{tenant}/{ident}")
    assert http_job["input"]["generation"] == expected_gen, http_job.get("input")
    assert http_job["input"]["sha256"] == input_sha
    assert http_job["input_generation"] == expected_gen
    assert http_job["input_sha256"] == input_sha
    assert http_job["artifact"]["input"]["sha256"] == input_sha
    return artifact


def verify_envelope_only(address, tenant, ident, job):
    artifact, _ = download_artifact(address, tenant, ident)
    payload_len = job["spec"]["units"] * job["spec"]["effort"]
    assert len(artifact) == job["artifact"]["size"]
    assert hashlib.sha256(artifact).hexdigest() == job["artifact"]["sha256"]
    assert hashlib.sha256(artifact[40:-32]).digest() == artifact[-32:]
    http_job = api(address, f"/jobs/{tenant}/{ident}")
    assert "input" not in http_job and not http_job.get("input_sha256"), http_job


def start_node(binary, data_dir):
    command = [binary, "serve", "-tcp", "127.0.0.1:0", "-http", "127.0.0.1:0",
               "-data", data_dir]
    process = subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    node = json.loads(process.stdout.readline())
    assert process.poll() is None
    return process, node


def main(binary):
    temp_root = tempfile.mkdtemp(prefix="qc-input-verify-")
    data_dir = pathlib.Path(temp_root) / "data"
    cand_dir = pathlib.Path(temp_root) / "candidates"
    data_dir.mkdir(parents=True)
    cand_dir.mkdir(parents=True)

    gen1 = build_gen1_input()
    gen1_sha = hashlib.sha256(gen1).hexdigest()
    assert len(gen1) == 4 << 20

    cand_a = patterned_input(0xA17E5, 1 << 20)
    cand_b = patterned_input(0xB0B5, 512 << 10)
    cand_c = patterned_input(0xC0FFEE, 256 << 10)
    path_a = cand_dir / "candidate-a.input"
    path_b = cand_dir / "candidate-b.input"
    path_c = cand_dir / "candidate-c.input"
    path_a.write_bytes(cand_a)
    path_b.write_bytes(cand_b)
    path_c.write_bytes(cand_c)
    sha_a, sha_b, sha_c = (hashlib.sha256(b).hexdigest() for b in (cand_a, cand_b, cand_c))

    process, node = start_node(binary, str(data_dir))
    summary = {"binary": binary, "node": node}
    try:
        address = node["http"]
        # Give the listener a moment; the startup line is printed after launch.
        api(address, "/health")

        # --- Initial generation is the deterministic built-in input --------
        status = api(address, "/render-input")
        assert status["generation"] == 1 and status["sha256"] == gen1_sha, status
        assert status["size"] == len(gen1) and len(status["generations"]) == 1
        health = api(address, "/health")
        assert health["input"]["generation"] == 1 and health["input"]["sha256"] == gen1_sha

        render_small = {"class": "render", "units": 2, "effort": 256, "seed": 9}
        with Client(node["tcp"], "studio") as client:
            # The work protocol also exposes input status control ops.
            tcp_status = client.ok("input_status")
            assert tcp_status["generation"] == 1 and tcp_status["sha256"] == gen1_sha
            assert client.ok("input")["generation"] == 1
            baseline = client.ok("submit", id="gen1-baseline", work=render_small)["job"]
            assert baseline["input"]["generation"] == 1 and baseline["input"]["sha256"] == gen1_sha
            job0 = wait_terminal(client, "gen1-baseline")
            assert job0["state"] == "succeeded", job0
            verify_render_artifact(address, "studio", "gen1-baseline", job0, gen1, 1)

            # --- Park the studio render lane so pre-switch jobs stay queued -
            policy = api(address, "/policy")
            assert policy["version"] == 1
            cfg = copy.deepcopy(policy["config"])
            cfg["tenants"]["studio"]["lanes"] = {
                "interactive": {"weight": 6, "active": 4, "queued": 128},
                "scan": {"weight": 2, "active": 4, "queued": 256},
                "render": {"weight": 1, "active": 0, "queued": 256},
            }
            updated = api(address, "/policy", "PUT", {"expected": 1, "config": cfg})
            assert updated["current"]["version"] == 2, updated

            q1_spec = {"class": "render", "units": 4, "effort": 256, "seed": 101}
            q2_spec = {"class": "render", "units": 4, "effort": 256, "seed": 102}
            big_spec = {"class": "render", "units": 64, "effort": 65536, "seed": 103}
            for ident, spec in (("old-q1", q1_spec), ("old-q2", q2_spec), ("old-big", big_spec)):
                receipt = client.ok("submit", id=ident, work=spec)["job"]
                assert receipt["state"] == "queued", receipt
                assert receipt["input"]["generation"] == 1
                assert receipt["input"]["sha256"] == gen1_sha
                assert receipt["input_revision"] == 1 and receipt["render_input"]["sha256"] == gen1_sha
                looked = client.ok("job", id=ident)
                assert looked["state"] == "queued" and looked["input_generation"] == 1

            # --- Invalid candidates are rejected and change nothing ----------
            code, fault = api_status(address, "/render-input", "PUT",
                                     {"path": str(cand_dir / "missing.input")})
            assert code == 400 and fault["code"] == "invalid_input", (code, fault)
            code, fault = api_status(address, "/render-input", "PUT", {"path": str(cand_dir)})
            assert code == 400 and fault["code"] == "invalid_input", (code, fault)
            code, fault = api_status(address, "/render-input", "PUT", {"path": ""})
            assert code == 400 and fault["code"] == "invalid_request", (code, fault)
            status = api(address, "/render-input")
            assert status["generation"] == 1 and len(status["generations"]) == 1

            # --- Other classes keep working through the failed switches -----
            interactive_spec = {"class": "interactive", "units": 2, "effort": 256, "seed": 7}
            scan_spec = {"class": "scan", "units": 6, "effort": 1234, "seed": 77}
            client.ok("submit", id="other-interactive", work=interactive_spec)
            client.ok("submit", id="other-scan", work=scan_spec)
            job_i = wait_terminal(client, "other-interactive")
            job_s = wait_terminal(client, "other-scan")
            assert job_i["state"] == "succeeded" and job_s["state"] == "succeeded", (job_i, job_s)
            verify_envelope_only(address, "studio", "other-interactive", job_i)
            verify_envelope_only(address, "studio", "other-scan", job_s)

            # --- Successful switch to candidate A over HTTP path API --------
            view_a = api(address, "/render-input", "PUT", {"path": str(path_a)})
            assert view_a["generation"] == 2, view_a
            assert view_a["sha256"] == sha_a and view_a["size"] == len(cand_a)
            assert view_a["previous"]["generation"] == 1
            assert view_a["current"]["sha256"] == sha_a

            n1_spec = {"class": "render", "units": 4, "effort": 256, "seed": 201}
            n1 = client.ok("submit", id="new-a-1", work=n1_spec)["job"]
            assert n1["input"]["generation"] == 2 and n1["input"]["sha256"] == sha_a

            # --- Switch to B through the shipped CLI -------------------------
            cli_out = subprocess.check_output(
                [binary, "input", "-http", address, "-path", str(path_b)], timeout=60)
            view_b = json.loads(cli_out)
            assert view_b["generation"] == 3 and view_b["sha256"] == sha_b, view_b
            n2_spec = {"class": "render", "units": 4, "effort": 256, "seed": 202}
            n2 = client.ok("submit", id="new-b-1", work=n2_spec)["job"]
            assert n2["input"]["generation"] == 3 and n2["input"]["sha256"] == sha_b

            # --- Switch to C by raw upload -----------------------------------
            request = urllib.request.Request(
                address + "/render-input", data=cand_c, method="PUT",
                headers={"Content-Type": "application/octet-stream"})
            with urllib.request.urlopen(request, timeout=60) as response:
                view_c = json.loads(response.read())
            assert view_c["generation"] == 4 and view_c["sha256"] == sha_c, view_c
            n3_spec = {"class": "render", "units": 4, "effort": 256, "seed": 203}
            n3 = client.ok("submit", id="new-c-1", work=n3_spec)["job"]
            assert n3["input"]["generation"] == 4 and n3["input"]["sha256"] == sha_c

            # --- Optimistic guard rejects a stale expected generation --------
            code, fault = api_status(address, "/render-input", "PUT",
                                     {"path": str(path_a), "expected_generation": 1})
            assert code == 409 and fault["code"] == "stale_input" and fault["revision"] == 4, (code, fault)
            assert api(address, "/render-input")["generation"] == 4

            # --- Restore render capacity; the pinned queues drain -----------
            cfg["tenants"]["studio"]["lanes"]["render"]["active"] = 4
            restored = api(address, "/policy", "PUT", {"expected": 2, "config": cfg})
            assert restored["current"]["version"] == 3, restored

            expectations = [
                ("old-q1", q1_spec, gen1, 1),
                ("old-q2", q2_spec, gen1, 1),
                ("old-big", big_spec, gen1, 1),
                ("new-a-1", n1_spec, cand_a, 2),
                ("new-b-1", n2_spec, cand_b, 3),
                ("new-c-1", n3_spec, cand_c, 4),
            ]
            final_jobs = {}
            for ident, spec, input_bytes, gen in expectations:
                job = wait_terminal(client, ident, timeout=120)
                assert job["state"] == "succeeded", (ident, job.get("error"), job)
                assert job["spec"] == spec
                assert job["input"]["generation"] == gen
                final_jobs[ident] = job
                verify_render_artifact(address, "studio", ident, job, input_bytes, gen)

            # --- Events, metrics and CLI status reflect the generations -----
            events = api(address, "/events?limit=512")["items"]
            replaced = [e for e in events if e["kind"] == "input_replaced"]
            failed = [e for e in events if e["kind"] == "input_replace_failed"]
            assert len(replaced) >= 3, [e["kind"] for e in events]
            assert {e["input_generation"] for e in replaced} >= {2, 3, 4}
            assert len(failed) >= 2
            metrics = api(address, "/metrics")
            artifacts = metrics["artifacts"]
            assert artifacts["input_generation"] == 4
            assert artifacts["input_sha256"] == sha_c
            assert artifacts["input_bytes"] == len(cand_c)
            assert artifacts["input_generations"] == 4

            cli_status = json.loads(subprocess.check_output(
                [binary, "input", "-http", address], timeout=60))
            assert cli_status["generation"] == 4 and len(cli_status["generations"]) == 4

            # The same generation state is visible over the work connection.
            assert client.ok("input_status")["generation"] == 4
            assert client.ok("input")["input_sha256"] == sha_c

            # --- Offline inspect still validates the v1 envelope -------------
            big_serial = final_jobs["old-big"]["serial"]
            qca_path = pathlib.Path(node["directory"]) / f"{big_serial}.qca"
            inspection = json.loads(subprocess.check_output(
                [binary, "inspect", str(qca_path)], timeout=30))
            assert inspection["header"]["serial"] == big_serial
            assert inspection["header"]["spec"] == big_spec

            summary["verified"] = [ident for ident, *_ in expectations]
            summary["generations"] = [
                {"generation": 1, "sha256": gen1_sha},
                {"generation": 2, "sha256": sha_a},
                {"generation": 3, "sha256": sha_b},
                {"generation": 4, "sha256": sha_c},
            ]
            print(json.dumps(summary))
    finally:
        process.terminate()
        try:
            _, stderr = process.communicate(timeout=15)
        except subprocess.TimeoutExpired:
            process.kill()
            process.communicate()
            raise
        if process.returncode != 0:
            raise RuntimeError(f"server exited unexpectedly {process.returncode}: {stderr.decode()}")


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else "/tmp/queuechisel")
