"""End-to-end verification for online tenant replacement with in-flight work.

Scenario (the QueueChisel X04 requirement):
  1. Old studio connection holds long-running jobs (same id `cross` plus more).
  2. Policy removes studio while work is in flight -> old generation retires.
  3. Policy immediately re-adds studio under the same name -> new generation.
  4. Old connection still waits/reads the OLD results; submitting a brand-new
     id is rejected with tenant_retired; the session stays alive.
  5. New connection submits the same id `cross` with different work and sees
     only the NEW result; old-only ids are missing for it.
  6. Both generations' running slots count against the node parallel cap;
     other tenants (archive) keep completing and the process stays healthy.

Usage: python3 -B replace_check.py /tmp/qc-new [--baseline]
"""

import json
import os
import pathlib
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request

PARALLEL = 3
OLD_LONG = {"class": "interactive", "units": 768, "effort": 16384, "seed": 101}
OLD_LONG_B = {"class": "interactive", "units": 768, "effort": 16384, "seed": 202}
OLD_QUEUED = {"class": "scan", "units": 64, "effort": 4096, "seed": 303}
ARCH_LONG = {"class": "interactive", "units": 1024, "effort": 8192, "seed": 404}
ARCH_QUICK = {"class": "scan", "units": 6, "effort": 1234, "seed": 505}
NEW_CROSS = {"class": "scan", "units": 32, "effort": 8192, "seed": 909}


class Client:
    def __init__(self, address, tenant, timeout=20):
        host, port = address.rsplit(":", 1)
        self.socket = socket.create_connection((host, int(port)), timeout=timeout)
        self.socket.settimeout(timeout)
        self.input = self.socket.makefile("rb")
        self.sequence = 0
        self.hello = self.request("hello", tenant=tenant)
        assert self.hello["ok"], self.hello
        self.hello_data = self.hello["data"]
        self.session = self.hello_data["session"]
        self.generation = self.hello_data.get("generation", 0)

    def request(self, op, **fields):
        self.sequence += 1
        body = {"seq": self.sequence, "op": op, **fields}
        self.socket.sendall(json.dumps(body).encode() + b"\n")
        line = self.input.readline()
        if not line:
            raise RuntimeError("connection closed")
        response = json.loads(line)
        assert response["seq"] == self.sequence, response
        return response

    def ok(self, op, **fields):
        result = self.request(op, **fields)
        if not result["ok"]:
            raise AssertionError(f"{op} failed: {result.get('error')}")
        return result["data"]

    def expect_fault(self, op, code, **fields):
        result = self.request(op, **fields)
        assert not result["ok"], f"{op} unexpectedly succeeded: {result}"
        fault = result["error"]
        assert fault["code"] == code, f"{op}: expected {code}, got {fault}"
        return fault

    def job(self, ident):
        return self.ok("job", id=ident)

    def wait_terminal(self, ident, timeout=30):
        deadline = time.time() + timeout
        last = None
        while time.time() < deadline:
            result = self.request("wait", id=ident, wait_ms=4000)
            if result["ok"]:
                return result["data"]
            last = result["error"]
            if last["code"] != "wait_expired":
                raise AssertionError(f"wait {ident} failed: {last}")
        raise AssertionError(f"wait {ident} timed out: {last}")

    def close(self):
        try:
            self.input.close()
            self.socket.close()
        except OSError:
            pass


def api(address, endpoint, method="GET", data=None, raw=False):
    body = None if data is None else json.dumps(data).encode()
    request = urllib.request.Request(address + endpoint, data=body, method=method)
    try:
        with urllib.request.urlopen(request, timeout=10) as response:
            payload = response.read()
            if raw:
                return response.status, response.headers, payload
            ctype = response.headers.get_content_type()
            return response.status, json.loads(payload) if ctype == "application/json" else payload
    except urllib.error.HTTPError as exc:
        payload = exc.read()
        try:
            parsed = json.loads(payload)
        except json.JSONDecodeError:
            parsed = payload.decode(errors="replace")
        return exc.code, parsed


def wait_for(predicate, timeout=15, interval=0.1, message="condition"):
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        last = predicate()
        if last:
            return last
        time.sleep(interval)
    raise AssertionError(f"timed out waiting for {message}; last={last}")


def verify_artifact(http_base, tenant, ident, generation, job):
    url = f"/jobs/{tenant}/{ident}/artifact"
    if generation:
        url += f"?generation={generation}"
    status, headers, blob = api(http_base, url, raw=True)
    assert status == 200, (status, blob[:200])
    assert len(blob) == job["artifact"]["size"], (len(blob), job["artifact"])
    import hashlib
    assert hashlib.sha256(blob).hexdigest() == job["artifact"]["sha256"]
    assert blob[:5] == b"QCHA\x01", blob[:5]
    assert hashlib.sha256(blob[40:-32]).digest() == blob[-32:]
    etag = headers.get("ETag", "")
    assert job["artifact"]["sha256"] in etag, etag
    return blob


class CapSampler(threading.Thread):
    def __init__(self, http_base, parallel):
        super().__init__(daemon=True)
        self.http_base = http_base
        self.parallel = parallel
        self.max_running = 0
        self.violations = []
        self.samples = 0
        self.retired_studio_active_samples = 0
        self.running_eq_cap_samples = 0
        self.stop_flag = threading.Event()

    def run(self):
        while not self.stop_flag.is_set():
            try:
                status, snap = api(self.http_base, "/activity")
                if status == 200:
                    self.samples += 1
                    running = snap["running"]
                    self.max_running = max(self.max_running, running)
                    if running > self.parallel:
                        self.violations.append(snap)
                    if running == self.parallel:
                        self.running_eq_cap_samples += 1
                    for view in snap.get("retired_tenants", []):
                        if view["name"] == "studio" and view["active"] > 0:
                            self.retired_studio_active_samples += 1
            except Exception as exc:  # noqa: BLE001
                self.violations.append({"sampler_error": str(exc)})
            self.stop_flag.wait(0.02)

    def stop(self):
        self.stop_flag.set()
        self.join(timeout=3)


def write_policy(path):
    binary = os.environ["QC_BINARY"]
    out = subprocess.run([binary, "defaults"], capture_output=True, text=True, check=True)
    cfg = json.loads(out.stdout)
    cfg["parallel"] = PARALLEL
    cfg["queued"] = 1024
    cfg["retained"] = 512
    cfg["tenants"]["studio"] = {"weight": 3, "active": 3, "queued": 256}
    cfg["tenants"]["archive"] = {"weight": 1, "active": 3, "queued": 256}
    path.write_text(json.dumps(cfg, indent=2))
    return cfg


def main():
    binary = sys.argv[1]
    baseline_mode = "--baseline" in sys.argv
    os.environ["QC_BINARY"] = binary
    workdir = pathlib.Path(tempfile.mkdtemp(prefix="qc-replace-"))
    data = workdir / "var"
    policy_path = workdir / "policy.json"
    write_policy(policy_path)
    log_path = workdir / "server.log"
    command = [binary, "serve", "-tcp", "127.0.0.1:0", "-http", "127.0.0.1:0",
               "-data", str(data), "-policy", str(policy_path)]
    log = open(log_path, "w")
    proc = subprocess.Popen(command, stdout=subprocess.PIPE, stderr=log, text=True)
    old = new = arch = None
    sampler = None
    try:
        startup_line = proc.stdout.readline()
        node = json.loads(startup_line)
        assert proc.poll() is None, proc.returncode
        tcp, http_base = node["tcp"], node["http"]
        print(f"[setup] node pid={node['pid']} tcp={tcp} http={http_base}")

        _, health0 = api(http_base, "/health")
        assert health0["ready"] and health0["revision"] == 1, health0
        _, process0 = api(http_base, "/process")

        # --- Old generation connections and work -----------------------
        old = Client(tcp, "studio")
        arch = Client(tcp, "archive")
        old_gen = old.generation
        print(f"[old] studio session={old.session} generation={old_gen}")
        if not baseline_mode:
            assert old_gen != 0

        old_cross_receipt = old.ok("submit", id="cross", work=OLD_LONG)["job"]
        old_a_receipt = old.ok("submit", id="old-a", work=OLD_LONG_B)["job"]
        old_q_receipt = old.ok("submit", id="old-q", work=OLD_QUEUED)["job"]
        arch_quick = arch.ok("submit", id="arch-quick", work=ARCH_QUICK)["job"]
        arch_long = arch.ok("submit", id="arch-long", work=ARCH_LONG)["job"]
        old_cross_serial = old_cross_receipt["serial"]
        print(f"[old] serials cross={old_cross_serial} old-a={old_a_receipt['serial']} "
              f"old-q={old_q_receipt['serial']}")

        # Wait until the old generation has two running jobs (fill 2 of 3
        # node slots); archive-long is expected to occupy the third.
        def old_two_running():
            status, snap = api(http_base, "/activity")
            if status != 200:
                return None
            studio = next((t for t in snap["tenants"] if t["name"] == "studio"), None)
            if studio and studio["active"] >= 2 and snap["running"] >= 2:
                return snap
            return None
        wait_for(old_two_running, timeout=10, message="old studio jobs running")
        arch_done = arch.wait_terminal("arch-quick", timeout=15)
        assert arch_done["state"] == "succeeded", arch_done
        print("[archive] arch-quick succeeded during old generation")

        # --- Preview + remove the busy tenant ---------------------------
        _, policy_doc = api(http_base, "/policy")
        assert policy_doc["version"] == 1
        remove_cfg = json.loads(json.dumps(policy_doc["config"]))
        del remove_cfg["tenants"]["studio"]
        status, preview = api(http_base, "/policy/preview", "POST",
                              {"expected": 1, "config": remove_cfg})
        if baseline_mode:
            assert status == 409 and preview["code"] == "tenant_busy", (status, preview)
            status, removed = api(http_base, "/policy", "PUT",
                                  {"expected": 1, "config": remove_cfg})
            assert status == 409 and removed["code"] == "tenant_busy", (status, removed)
            print("[baseline] preview+PUT removal of busy tenant rejected with tenant_busy")
            return
        assert status == 200, (status, preview)
        assert any(r["tenant"] == "studio" and r["generation"] == old_gen
                   and r["running"] >= 2 for r in preview.get("retirements", [])), preview
        print(f"[policy] preview retirements={preview.get('retirements')}")

        status, removed = api(http_base, "/policy", "PUT",
                              {"expected": 1, "config": remove_cfg})
        assert status == 200, (status, removed)
        assert removed["current"]["version"] == 2, removed
        rets = removed.get("retirements", [])
        assert len(rets) == 1 and rets[0]["generation"] == old_gen, rets
        print(f"[policy] studio retired: {rets[0]}")

        # A brand-new hello for the missing name must fail in the gap.
        gap_host, gap_port = tcp.rsplit(":", 1)
        gap_sock = socket.create_connection((gap_host, int(gap_port)), timeout=5)
        gap_sock.sendall(json.dumps({"seq": 1, "op": "hello", "tenant": "studio"}).encode() + b"\n")
        gap_reply = json.loads(gap_sock.makefile("rb").readline())
        assert gap_reply["ok"] is False and gap_reply["error"]["code"] == "unknown_tenant", gap_reply
        gap_sock.close()

        # --- Immediately re-onboard the same name as a new generation -----
        add_cfg = json.loads(json.dumps(remove_cfg))
        add_cfg["tenants"]["studio"] = {"weight": 9, "active": 2, "queued": 128}
        status, added = api(http_base, "/policy", "PUT",
                            {"expected": 2, "config": add_cfg})
        assert status == 200, (status, added)
        assert added["current"]["version"] == 3, added
        print("[policy] studio re-added as a new generation (revision 3)")

        sampler = CapSampler(http_base, PARALLEL)
        sampler.start()

        new = Client(tcp, "studio")
        new_gen = new.generation
        assert new_gen != 0 and new_gen != old_gen, (old_gen, new_gen)
        assert new.session != old.session
        print(f"[new] studio session={new.session} generation={new_gen}")

        # New connection submits the SAME id with DIFFERENT work.
        new_cross_receipt = new.ok("submit", id="cross", work=NEW_CROSS)["job"]
        new_cross_serial = new_cross_receipt["serial"]
        assert new_cross_serial != old_cross_serial
        assert new_cross_receipt["generation"] == new_gen
        assert new_cross_receipt["spec"] == NEW_CROSS
        print(f"[new] cross accepted serial={new_cross_serial} gen={new_gen} "
              f"(old serial={old_cross_serial})")

        # The new job must be blocked by the shared node cap while old jobs
        # still occupy slots; observe it queued at least once.
        observed_queued = False
        deadline = time.time() + 2.0
        while time.time() < deadline:
            state = new.job("cross")["state"]
            if state == "queued":
                observed_queued = True
                break
            time.sleep(0.05)
        assert observed_queued, "new-generation same-id job was not queued behind shared cap"
        status, snap = api(http_base, "/activity")
        assert snap["running"] <= PARALLEL
        retired_studio = next((t for t in snap.get("retired_tenants", [])
                               if t["name"] == "studio"), None)
        current_studio = next((t for t in snap["tenants"] if t["name"] == "studio"), None)
        assert retired_studio and retired_studio["generation"] == old_gen and retired_studio.get("retired")
        assert current_studio and current_studio["generation"] == new_gen and not current_studio.get("retired", False)
        print(f"[capacity] activity running={snap['running']} "
              f"retired_studio_active={retired_studio['active']} "
              f"new_studio_active={current_studio['active']}")

        # Archive keeps submitting during the swap; it queues on the node cap
        # until the two old long jobs release slots.
        arch_late = arch.ok("submit", id="arch-late", work=ARCH_QUICK)["job"]
        arch_late_state = arch.job("arch-late")["state"]
        print(f"[archive] arch-late accepted state={arch_late_state} serial={arch_late['serial']}")

        # --- Old connection: reads and waits on the ORIGINAL results ------
        old_cross = old.wait_terminal("cross", timeout=40)
        assert old_cross["state"] == "succeeded", old_cross
        assert old_cross["serial"] == old_cross_serial
        assert old_cross["generation"] == old_gen
        assert old_cross["spec"] == OLD_LONG
        print(f"[old] cross completed serial={old_cross['serial']} sha={old_cross['artifact']['sha256'][:16]}")
        verify_artifact(http_base, "studio", "cross", old_gen, old_cross)

        old_a = old.wait_terminal("old-a", timeout=40)
        assert old_a["state"] == "succeeded" and old_a["serial"] == old_a_receipt["serial"]
        assert old_a["generation"] == old_gen and old_a["spec"] == OLD_LONG_B
        verify_artifact(http_base, "studio", "old-a", old_gen, old_a)

        old_q = old.wait_terminal("old-q", timeout=40)
        assert old_q["state"] == "succeeded" and old_q["serial"] == old_q_receipt["serial"]
        assert old_q["generation"] == old_gen
        print(f"[old] old-a and old-q completed (gen {old_gen})")

        # The old connection must reject brand-new ids but stay usable.
        fault = old.expect_fault("submit", "tenant_retired",
                                 id="brand-new-after-swap", work=OLD_QUEUED)
        print(f"[old] new id rejected: {fault['code']}: {fault['detail'][:80]}")
        pong = old.ok("ping")
        assert pong["session"] == old.session
        still_old = old.job("cross")
        assert still_old["serial"] == old_cross_serial and still_old["generation"] == old_gen
        old_list = old.ok("list", limit=128)
        old_ids = {j["id"]: j["generation"] for j in old_list["jobs"]}
        assert old_ids == {"cross": old_gen, "old-a": old_gen, "old-q": old_gen}, old_ids
        print(f"[old] list namespace={old_ids}")

        # Idempotent replay of an existing old id still returns the old receipt.
        replay = old.ok("submit", id="cross", work=OLD_LONG)
        assert replay["duplicate"] and replay["job"]["serial"] == old_cross_serial
        print("[old] duplicate replay of existing old id preserved")

        # --- New connection: isolated new namespace -----------------------
        new_cross = new.wait_terminal("cross", timeout=40)
        assert new_cross["state"] == "succeeded", new_cross
        assert new_cross["serial"] == new_cross_serial and new_cross["generation"] == new_gen
        assert new_cross["spec"] == NEW_CROSS
        assert new_cross["artifact"]["sha256"] != old_cross["artifact"]["sha256"]
        print(f"[new] cross completed serial={new_cross['serial']} "
              f"sha={new_cross['artifact']['sha256'][:16]}")
        verify_artifact(http_base, "studio", "cross", new_gen, new_cross)

        # Default admin lookup (no generation) sees the NEW customer's artifact;
        # the pinned old generation still serves the old artifact bytes.
        status, default_job = api(http_base, "/jobs/studio/cross")
        assert status == 200 and default_job["generation"] == new_gen, default_job
        default_blob = api(http_base, "/jobs/studio/cross", raw=True)[2]
        old_blob = api(http_base, "/jobs/studio/cross?generation=%d" % old_gen, raw=True)[2]
        new_blob = api(http_base, "/jobs/studio/cross?generation=%d" % new_gen, raw=True)[2]
        assert default_blob == new_blob and old_blob != new_blob
        print("[admin] default job/artifact resolves to new generation; "
              "pinned ?generation= reaches the old one")

        # New connection cannot see old-only ids.
        new.expect_fault("job", "job_missing", id="old-a")
        new.expect_fault("wait", "job_missing", id="old-q", wait_ms=1000)
        new_list = new.ok("list", limit=128)
        assert [j["id"] for j in new_list["jobs"]] == ["cross"], new_list["jobs"]
        print("[new] cannot see old generation jobs")

        # --- Other tenants finish and the service keeps running -----------
        for ident, receipt_serial in [("arch-long", arch_long["serial"]),
                                      ("arch-late", arch_late["serial"]),
                                      ("arch-quick", arch_quick["serial"])]:
            done = arch.wait_terminal(ident, timeout=40)
            assert done["state"] == "succeeded", (ident, done)
            assert done["serial"] == receipt_serial
        arch_fresh = arch.ok("submit", id="arch-after", work=ARCH_QUICK)["job"]
        arch_fresh_done = arch.wait_terminal("arch-after", timeout=20)
        assert arch_fresh_done["state"] == "succeeded"
        print("[archive] all archive jobs (including post-swap and post-drain) succeeded")

        sampler.stop()
        assert not sampler.violations, sampler.violations[:3]
        assert sampler.max_running <= PARALLEL
        assert sampler.running_eq_cap_samples > 0, "node cap was never saturated in samples"
        assert sampler.retired_studio_active_samples > 0, "retired generation never observed running"
        print(f"[capacity] samples={sampler.samples} max_running={sampler.max_running} "
              f"cap_saturated_samples={sampler.running_eq_cap_samples} "
              f"retired_active_samples={sampler.retired_studio_active_samples}")

        # Service process identity is stable and still reporting.
        _, health1 = api(http_base, "/health")
        _, process1 = api(http_base, "/process")
        assert health1["instance"] == health0["instance"] and health1["pid"] == node["pid"]
        assert process1["pid"] == process0["pid"]
        assert process1["kernel"]["start_ticks"] == process0["kernel"]["start_ticks"]
        assert process1["kernel"]["read_syscalls"] >= process0["kernel"]["read_syscalls"]
        print(f"[service] pid={process1['pid']} read_syscalls "
              f"{process0['kernel']['read_syscalls']}->{process1['kernel']['read_syscalls']}")

        # Events record the lifecycle and generations.
        status, events = api(http_base, "/events?limit=512")
        kinds = [(e["kind"], e.get("tenant"), e.get("generation", 0)) for e in events["items"]]
        assert ("tenant_retired", "studio", old_gen) in kinds, kinds
        assert ("tenant_generation_added", "studio", new_gen) in kinds, kinds
        bound = [e for e in events["items"] if e["kind"] == "connection_bound" and e.get("tenant") == "studio"]
        bound_gens = {e.get("generation") for e in bound}
        assert {old_gen, new_gen} <= bound_gens, bound_gens
        print(f"[events] lifecycle + bound generations recorded: {sorted(bound_gens)}")

        # Session metrics expose both studio generations as distinct sessions.
        status, metrics = api(http_base, "/metrics?sessions=1")
        sessions = metrics["ledger"]["connections"]["active"]
        studio_sessions = [s for s in sessions if s.get("tenant") == "studio"]
        gens = {s.get("generation") for s in studio_sessions}
        assert old_gen in gens and new_gen in gens, (sessions, gens)
        print(f"[metrics] active studio sessions by generation: {sorted(gens)}")

        print(json.dumps({
            "result": "PASS",
            "pid": node["pid"],
            "old_generation": old_gen,
            "new_generation": new_gen,
            "old_cross_serial": old_cross_serial,
            "new_cross_serial": new_cross_serial,
            "max_running": sampler.max_running,
            "cap_parallel": PARALLEL,
        }))
    finally:
        if sampler is not None:
            sampler.stop()
        for client in (old, new, arch):
            if client is not None:
                client.close()
        proc.terminate()
        try:
            _, stderr = proc.communicate(timeout=12)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.communicate()
            raise
        log.close()
        if proc.returncode not in (0, -15, -9):
            print(f"server exited {proc.returncode}; log tail:\n"
                  + pathlib.Path(log_path).read_text()[-4000:], file=sys.stderr)
            raise AssertionError(f"server unexpected exit {proc.returncode}")
        if os.environ.get("QC_KEEP_DIR"):
            print(f"[keep] workdir preserved at {workdir}")
        else:
            shutil.rmtree(workdir, ignore_errors=True)


if __name__ == "__main__":
    main()
