#!/usr/bin/env python3
"""End-to-end check for QueueChisel atomic group (batch) admission.

Drives a fresh QueueChisel process over its work TCP protocol and operations
HTTP API, exercising:

  * one mixed-class group accepted atomically with ordered receipts;
  * identical whole-group retries returning the original receipts and not
    consuming extra quota or accepted counters;
  * spec conflicts and queue overflows rejecting the ENTIRE group with no
    receipts, occupancy, serials or visible jobs;
  * concurrent batch connections adjudicated against the real remaining
    capacity (single-item and multi-item atomic groups);
  * online policy de-rating immediately changing the admission verdict;
  * accepted group jobs executing and producing artifacts;
  * retries after completion still returning the original receipts.

Usage: python3 -B scripts/batch_check.py [path-to-queuechisel-binary]
"""

import hashlib
import json
import pathlib
import socket
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request


class Client:
    def __init__(self, address, tenant="studio", timeout=4):
        host, port = address.rsplit(":", 1)
        self.socket = socket.create_connection((host, int(port)), timeout=timeout)
        self.input = self.socket.makefile("rb")
        self.sequence = 0
        hello = self.request("hello", tenant=tenant)
        assert hello["ok"], hello
        self.session = hello["data"]["session"]

    def request(self, op, **fields):
        self.sequence += 1
        body = {"seq": self.sequence, "op": op, **fields}
        self.socket.sendall(json.dumps(body).encode() + b"\n")
        line = self.input.readline()
        assert line, "connection closed"
        response = json.loads(line)
        assert response["seq"] == self.sequence, response
        return response

    def ok(self, op, **fields):
        response = self.request(op, **fields)
        assert response["ok"], response
        return response["data"]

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


def api(address, endpoint, method="GET", data=None):
    raw = None if data is None else json.dumps(data).encode()
    request = urllib.request.Request(address + endpoint, data=raw, method=method)
    with urllib.request.urlopen(request, timeout=6) as response:
        payload = response.read()
        if response.headers.get_content_type() == "application/json":
            return json.loads(payload)
        return payload


def expect_http_error(address, endpoint, code):
    try:
        api(address, endpoint)
    except urllib.error.HTTPError as exc:
        assert exc.code == code, (endpoint, exc.code, exc.read())
        return json.loads(exc.read()) if exc.headers.get_content_type() == "application/json" else None
    raise AssertionError(f"expected HTTP {code} for {endpoint}")


def wait_for(api_addr, client, ident, timeout_s=30):
    deadline = time.time() + timeout_s
    last = None
    while time.time() < deadline:
        response = client.request("wait", id=ident, wait_ms=2000)
        if response["ok"]:
            return response["data"]
        last = response.get("error")
        assert last and last["code"] == "wait_expired", response
    raise AssertionError(f"timed out waiting for {ident}: {last}")


def activity_lanes(activity, tenant="studio"):
    for view in activity["tenants"]:
        if view["name"] == tenant:
            return view, {lane["class"]: lane for lane in view["lanes"]}
    raise AssertionError("tenant missing from activity")


def run_check(binary):
    with tempfile.TemporaryDirectory(prefix="qc-batch-") as temp:
        command = [binary, "serve", "-tcp", "127.0.0.1:0", "-http", "127.0.0.1:0", "-data", temp]
        process = subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        try:
            startup = json.loads(process.stdout.readline())
            assert process.poll() is None
            tcp_addr = startup["tcp"]
            http_addr = startup["http"]

            def put_config(mutate):
                current = api(http_addr, "/policy")
                config = json.loads(json.dumps(current["config"]))  # deep copy
                mutate(config)
                updated = api(http_addr, "/policy", "PUT", {"expected": current["version"], "config": config})
                return updated["current"]["version"], config

            with Client(tcp_addr) as main:
                original_config = api(http_addr, "/policy")["config"]

                # ---- Phase 1: park every class lane and set tight caps ----
                def park(config):
                    for name in ("interactive", "scan", "render"):
                        config["lanes"][name]["active"] = 0
                        config["lanes"][name]["queued"] = 8
                    config["queued"] = 128
                    config["tenants"]["studio"]["queued"] = 64

                revision, _ = put_config(park)
                assert revision == 2, revision

                # ---- Phase 2: mixed-class group accepted atomically ----
                s_inter = {"class": "interactive", "units": 1, "effort": 32, "seed": 101}
                s_scan = {"class": "scan", "units": 2, "effort": 256, "seed": 102}
                s_render = {"class": "render", "units": 4, "effort": 256, "seed": 103}
                group = [
                    {"id": "g1-inter", "work": s_inter},
                    {"id": "g1-scan", "work": s_scan},
                    {"id": "g1-render", "work": s_render},
                ]
                accepted = main.request("batch", jobs=group)
                assert accepted["ok"], accepted
                data = accepted["data"]
                assert data["revision"] == 2 and data["count"] == 3
                assert data["accepted"] == 3 and data["duplicates"] == 0, data
                receipts = data["receipts"]
                assert [r["job"]["serial"] for r in receipts] == [1, 2, 3]
                assert [r["job"]["id"] for r in receipts] == ["g1-inter", "g1-scan", "g1-render"]
                assert all(not r["duplicate"] for r in receipts)
                # Alias slices and flat identity fields must agree.
                assert [r["serial"] for r in data["jobs"]] == [1, 2, 3]
                assert data["jobs"][2]["job"]["spec"] == s_render
                assert data["results"][0]["job"]["tenant"] == "studio"

                # ---- Phase 3: occupancy reflected per queue ----
                activity = api(http_addr, "/activity")
                tenant_view, lanes = activity_lanes(activity)
                assert activity["queued"] == 3, activity
                assert tenant_view["queued"] == 3
                assert lanes["interactive"]["queued"] == 1
                assert lanes["scan"]["queued"] == 1
                assert lanes["render"]["queued"] == 1

                # ---- Phase 4: identical retry keeps receipts, no quota ----
                retried = main.request("batch", jobs=group)
                assert retried["ok"], retried
                retry_data = retried["data"]
                assert retry_data["accepted"] == 0 and retry_data["duplicates"] == 3, retry_data
                for first, again in zip(receipts, retry_data["receipts"]):
                    assert again["duplicate"] is True
                    assert again["job"]["serial"] == first["job"]["serial"]
                    assert again["job"]["accepted"] == first["job"]["accepted"]
                    assert again["job"]["state"] == first["job"]["state"]
                activity = api(http_addr, "/activity")
                assert activity["queued"] == 3, activity
                _, lanes = activity_lanes(activity)
                assert sum(lane["queued"] for lane in lanes.values()) == 3
                metrics = api(http_addr, "/metrics")
                assert metrics["ledger"]["node_total"]["accepted"] == 3, metrics["ledger"]

                # ---- Phase 5: spec conflict rejects the whole group ----
                conflict_group = [
                    {"id": "g1-inter", "work": {**s_inter, "effort": 64}},
                    {"id": "g2-new", "work": s_scan},
                ]
                conflict = main.request("batch", jobs=conflict_group)
                assert not conflict["ok"], conflict
                fault = conflict["error"]
                assert fault["code"] == "job_conflict", fault
                assert fault.get("index", 0) == 0 and fault["job_id"] == "g1-inter", fault
                expect_http_error(http_addr, "/jobs/studio/g2-new", 404)
                activity = api(http_addr, "/activity")
                assert activity["queued"] == 3
                assert api(http_addr, "/metrics")["ledger"]["node_total"]["accepted"] == 3

                # ---- Phase 6: group overflow projects within the group ----
                def set_interactive_cap(config, queued):
                    config["lanes"]["interactive"]["queued"] = queued

                put_config(lambda c: set_interactive_cap(c, 2))  # occupancy 1 -> one free
                overflow_group = [
                    {"id": "g3-a", "work": s_inter},
                    {"id": "g3-b", "work": s_inter},
                ]
                overflow = main.request("batch", jobs=overflow_group)
                assert not overflow["ok"], overflow
                fault = overflow["error"]
                assert fault["code"] == "lane_queue_full", fault
                assert fault["index"] == 1 and fault["job_id"] == "g3-b", fault
                expect_http_error(http_addr, "/jobs/studio/g3-a", 404)
                expect_http_error(http_addr, "/jobs/studio/g3-b", 404)
                activity = api(http_addr, "/activity")
                _, lanes = activity_lanes(activity)
                assert lanes["interactive"]["queued"] == 1, lanes["interactive"]
                assert activity["queued"] == 3

                # Tenant-level cap de-rate verdict.
                def set_tenant_queue(config, tenant, queued):
                    config["tenants"][tenant]["queued"] = queued

                put_config(lambda c: set_tenant_queue(c, "studio", 3))
                tenant_block = main.request("batch", jobs=[{"id": "g4-tenant", "work": s_scan}])
                assert not tenant_block["ok"], tenant_block
                assert tenant_block["error"]["code"] == "tenant_queue_full", tenant_block["error"]
                expect_http_error(http_addr, "/jobs/studio/g4-tenant", 404)

                # ---- Phase 7: concurrent singles fill the 5 free lane slots ----
                def open_race_cap(config):
                    config["lanes"]["interactive"]["queued"] = 6
                    config["tenants"]["studio"]["queued"] = 64
                    config["queued"] = 128

                put_config(open_race_cap)  # interactive occupancy is 1 -> 5 free

                race_results = []
                race_lock = threading.Lock()
                barrier = threading.Barrier(12)

                def race_worker(i):
                    with Client(tcp_addr) as client:
                        barrier.wait()
                        response = client.request("batch", jobs=[
                            {"id": f"race-{i}", "work": {"class": "interactive", "units": 1, "effort": 16, "seed": 200 + i}}
                        ])
                    with race_lock:
                        race_results.append((i, response))

                threads = [threading.Thread(target=race_worker, args=(i,)) for i in range(12)]
                for thread in threads:
                    thread.start()
                for thread in threads:
                    thread.join(timeout=15)
                    assert not thread.is_alive(), "race worker hung"

                successes = [(i, r) for i, r in race_results if r["ok"]]
                failures = [(i, r) for i, r in race_results if not r["ok"]]
                assert len(successes) == 5, [(i, r.get("error")) for i, r in race_results]
                assert len(failures) == 7
                assert all(r["error"]["code"] == "lane_queue_full" for _, r in failures), \
                    [r["error"] for _, r in failures]
                race_serials = sorted(r["data"]["receipts"][0]["job"]["serial"] for _, r in successes)
                assert race_serials == [4, 5, 6, 7, 8], race_serials
                for i, r in successes:
                    job = api(http_addr, f"/jobs/studio/race-{i}")
                    assert job["state"] == "queued" and job["serial"] == r["data"]["receipts"][0]["job"]["serial"]
                for i, _ in failures:
                    expect_http_error(http_addr, f"/jobs/studio/race-{i}", 404)
                activity = api(http_addr, "/activity")
                _, lanes = activity_lanes(activity)
                assert lanes["interactive"]["queued"] == 6, lanes["interactive"]

                # ---- Phase 8: concurrent atomic pairs cannot partially land ----
                put_config(lambda c: set_interactive_cap(c, 10))  # occupancy 6 -> 4 free

                pair_results = []
                pair_lock = threading.Lock()
                pair_barrier = threading.Barrier(8)

                def pair_worker(g):
                    with Client(tcp_addr) as client:
                        pair_barrier.wait()
                        response = client.request("batch", jobs=[
                            {"id": f"pair-{g}-a", "work": {"class": "interactive", "units": 1, "effort": 16, "seed": 300 + g}},
                            {"id": f"pair-{g}-b", "work": {"class": "interactive", "units": 1, "effort": 16, "seed": 400 + g}},
                        ])
                    with pair_lock:
                        pair_results.append((g, response))

                pair_threads = [threading.Thread(target=pair_worker, args=(g,)) for g in range(8)]
                for thread in pair_threads:
                    thread.start()
                for thread in pair_threads:
                    thread.join(timeout=15)
                    assert not thread.is_alive(), "pair worker hung"

                pair_ok = [(g, r) for g, r in pair_results if r["ok"]]
                pair_bad = [(g, r) for g, r in pair_results if not r["ok"]]
                assert len(pair_ok) == 2, [(g, r.get("error")) for g, r in pair_results]
                assert len(pair_bad) == 6
                assert all(r["error"]["code"] == "lane_queue_full" for _, r in pair_bad)
                pair_serials = sorted(s["job"]["serial"] for _, r in pair_ok for s in r["data"]["receipts"])
                assert pair_serials == [9, 10, 11, 12], pair_serials
                for g, r in pair_ok:
                    assert r["data"]["accepted"] == 2 and all(not x["duplicate"] for x in r["data"]["receipts"])
                    for suffix in ("a", "b"):
                        assert api(http_addr, f"/jobs/studio/pair-{g}-{suffix}")["state"] == "queued"
                for g, _ in pair_bad:
                    expect_http_error(http_addr, f"/jobs/studio/pair-{g}-a", 404)
                    expect_http_error(http_addr, f"/jobs/studio/pair-{g}-b", 404)
                activity = api(http_addr, "/activity")
                _, lanes = activity_lanes(activity)
                assert lanes["interactive"]["queued"] == 10, lanes["interactive"]

                # ---- Phase 9: online de-rating is used at acceptance time ----
                put_config(lambda c: set_interactive_cap(c, 3))  # 10 queued, cap now 3
                derated = main.request("batch", jobs=[{"id": "derate-1", "work": s_inter}])
                assert not derated["ok"]
                assert derated["error"]["code"] == "lane_queue_full", derated["error"]
                expect_http_error(http_addr, "/jobs/studio/derate-1", 404)

                # Lowering the tenant cap below current occupancy also rules.
                put_config(lambda c: set_tenant_queue(c, "studio", 10))
                derated_tenant = main.request("batch", jobs=[{"id": "derate-2", "work": s_scan}])
                assert not derated_tenant["ok"]
                assert derated_tenant["error"]["code"] == "tenant_queue_full", derated_tenant["error"]

                # ---- Phase 10: restore policy; the admitted group executes ----
                current = api(http_addr, "/policy")
                api(http_addr, "/policy", "PUT", {"expected": current["version"], "config": original_config})

                for ident, spec in (("g1-inter", s_inter), ("g1-scan", s_scan), ("g1-render", s_render)):
                    terminal = wait_for(http_addr, main, ident)
                    assert terminal["state"] == "succeeded", terminal
                    assert terminal["serial"] == receipts[{"g1-inter": 0, "g1-scan": 1, "g1-render": 2}[ident]]["job"]["serial"]
                    assert terminal["spec"] == spec

                artifact = api(http_addr, "/jobs/studio/g1-render/artifact")
                assert artifact[:5] == b"QCHA\x01"
                job = api(http_addr, "/jobs/studio/g1-render")
                assert hashlib.sha256(artifact).hexdigest() == job["artifact"]["sha256"]
                assert hashlib.sha256(artifact[40:-32]).digest() == artifact[-32:]

                # Wait for every admitted job (12 total) to drain.
                deadline = time.time() + 45
                while time.time() < deadline:
                    activity = api(http_addr, "/activity")
                    if activity["queued"] == 0 and activity["running"] == 0:
                        break
                    time.sleep(0.2)
                else:
                    raise AssertionError(f"work did not drain: {api(http_addr, '/activity')}")

                metrics = api(http_addr, "/metrics")
                total = metrics["ledger"]["node_total"]
                assert total["accepted"] == 12, total
                assert total["succeeded"] == 12, total

                # ---- Phase 11: post-completion retry still idempotent ----
                final_retry = main.request("batch", jobs=group)
                assert final_retry["ok"], final_retry
                fd = final_retry["data"]
                assert fd["accepted"] == 0 and fd["duplicates"] == 3
                assert [r["job"]["serial"] for r in fd["receipts"]] == [1, 2, 3]
                assert all(r["duplicate"] for r in fd["receipts"])

            print(json.dumps({
                "status": "ok",
                "batch_contract": "atomic",
                "mixed_group_serial": [1, 2, 3],
                "race_singles_admitted": 5,
                "race_pairs_groups_admitted": 2,
                "total_jobs_succeeded": 12,
                "tcp": tcp_addr,
                "http": http_addr,
            }))
            return 0
        finally:
            process.terminate()
            try:
                _, stderr = process.communicate(timeout=12)
            except subprocess.TimeoutExpired:
                process.kill()
                process.communicate()
                raise
            if process.returncode not in (0, -15):
                print(f"server exited {process.returncode}: {stderr}", file=sys.stderr)
                return 1


def main(argv):
    binary = argv[1] if len(argv) > 1 else "/tmp/queuechisel"
    if not pathlib.Path(binary).exists():
        print(f"binary not found: {binary}", file=sys.stderr)
        return 2
    try:
        return run_check(binary)
    except AssertionError as exc:
        import traceback
        traceback.print_exc()
        print(f"BATCH CHECK FAILED: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main(sys.argv))
