"""End-to-end verification for QueueChisel deadline-bounded draining.

Drives a real QueueChisel process over its TCP work protocol and HTTP
operations API:

  1. a deadline drain with queued jobs, a lease that completes inside the
     grace window and a long lease killed at the deadline;
  2. an early drain where every lease finishes before the deadline and the
     node closes ahead of it;
  3. the `queuechisel drain` CLI driving the same flow and waiting for exit.

Usage: python3 -B scripts/drain_smoke.py /path/to/queuechisel
"""

import copy
import hashlib
import json
import os
import pathlib
import socket
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request


class Client:
    def __init__(self, address, tenant):
        host, port = address.rsplit(":", 1)
        self.socket = socket.create_connection((host, int(port)), timeout=6)
        self.input = self.socket.makefile("rb")
        self.sequence = 0
        self.session = self.ok("hello", tenant=tenant)["session"]

    def request(self, op, **fields):
        self.sequence += 1
        body = {"seq": self.sequence, "op": op, **fields}
        self.socket.sendall(json.dumps(body).encode() + b"\n")
        line = self.input.readline()
        if not line:
            raise AssertionError("work connection closed before a response")
        response = json.loads(line)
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


def api(address, endpoint, method="GET", data=None, timeout=6):
    raw = None if data is None else json.dumps(data).encode()
    request = urllib.request.Request(address + endpoint, data=raw, method=method)
    with urllib.request.urlopen(request, timeout=timeout) as response:
        payload = response.read()
        if response.headers.get_content_type() == "application/json":
            return json.loads(payload)
        return payload


def start_node(binary, directory):
    command = [binary, "serve", "-tcp", "127.0.0.1:0", "-http", "127.0.0.1:0", "-data", directory]
    process = subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    line = process.stdout.readline()
    node = json.loads(line)
    assert process.poll() is None, f"node exited early: {process.stderr.read()}"
    assert node["tcp"].startswith("127.0.0.1:"), node
    assert node["http"].startswith("http://127.0.0.1:"), node
    return process, node


def stop_node(process):
    if process.poll() is None:
        process.terminate()
        try:
            _, stderr = process.communicate(timeout=12)
        except subprocess.TimeoutExpired:
            process.kill()
            process.communicate()
            raise AssertionError(f"node did not stop: {stderr}")


def install_caps(http, expected, parallel, studio_active, interactive_active):
    config = api(http, "/policy")["config"]
    patch = copy.deepcopy(config)
    patch["parallel"] = parallel
    patch["tenants"]["studio"]["active"] = studio_active
    patch["tenants"]["studio"]["lanes"] = {
        "interactive": {"weight": 6, "active": interactive_active, "queued": 128}
    }
    updated = api(http, "/policy", "PUT", {"expected": expected, "config": patch})
    return updated["current"]["version"]


def wait_state(client, job_id, states, timeout=10.0, interval=0.02):
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        job = client.ok("job", id=job_id)
        last = job
        if job["state"] in states:
            return job
        time.sleep(interval)
    raise AssertionError(f"job {job_id} never reached {states}; last={last}")


def poll_drain_complete(http, timeout=15.0):
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        try:
            info = api(http, "/drain", timeout=3)
        except (urllib.error.URLError, ConnectionError, OSError):
            time.sleep(0.02)
            continue
        last = info
        if info.get("phase") == "complete":
            return info
        time.sleep(0.02)
    raise AssertionError(f"drain never completed; last={last}")


def check_new_hello_refused(tcp_address):
    host, port = tcp_address.rsplit(":", 1)
    sock = socket.create_connection((host, int(port)), timeout=4)
    try:
        reader = sock.makefile("rb")
        sock.sendall(json.dumps({"seq": 1, "op": "hello", "tenant": "studio"}).encode() + b"\n")
        response = json.loads(reader.readline())
        assert response["ok"] is False, response
        assert response["error"]["code"] == "draining", response
    finally:
        sock.close()


def verify_artifact_bytes(artifact, job):
    assert len(artifact) == job["artifact"]["size"], (len(artifact), job["artifact"]["size"])
    assert hashlib.sha256(artifact).hexdigest() == job["artifact"]["sha256"]
    assert artifact[:5] == b"QCHA\x01", artifact[:5]
    assert hashlib.sha256(artifact[40:-32]).digest() == artifact[-32:]


def assert_directory_clean(directory, killed_serials, kept_serials):
    names = os.listdir(directory)
    for name in names:
        assert not name.startswith(".pending-"), f"partial artifact remains: {name}"
    for serial in killed_serials:
        assert not pathlib.Path(directory, f"{serial}.qca").exists(), f"killed artifact published: {serial}.qca"
    for serial in kept_serials:
        assert pathlib.Path(directory, f"{serial}.qca").exists(), f"successful artifact missing: {serial}.qca"


def inspect_artifact(binary, directory, serial):
    path = pathlib.Path(directory, f"{serial}.qca")
    inspection = json.loads(subprocess.check_output([binary, "inspect", str(path)]))
    assert inspection["header"]["serial"] == serial, inspection


TINY = {"class": "interactive", "units": 1, "effort": 64, "seed": 1}
MEDIUM_GRACE = {"class": "interactive", "units": 256, "effort": 8192, "seed": 101}
LONG_VICTIM = {"class": "interactive", "units": 16384, "effort": 32768, "seed": 202}


def scenario_deadline_drain(binary):
    with tempfile.TemporaryDirectory(prefix="qc-drain-deadline-") as temp:
        process, node = start_node(binary, temp)
        try:
            http, tcp, directory = node["http"], node["tcp"], node["directory"]
            version = install_caps(http, 1, parallel=2, studio_active=2, interactive_active=2)
            assert version == 2, version

            with Client(tcp, "studio") as studio, Client(tcp, "archive") as archive:
                grace = studio.ok("submit", id="grace-ok", work=MEDIUM_GRACE)["job"]
                victim = studio.ok("submit", id="victim-long", work=LONG_VICTIM)["job"]
                wait_state(studio, "grace-ok", {"running"}, timeout=5)
                wait_state(studio, "victim-long", {"running"}, timeout=5)
                q1 = studio.ok("submit", id="queue-1", work=TINY)["job"]
                q2 = studio.ok("submit", id="queue-2",
                              work={"class": "scan", "units": 1, "effort": 32, "seed": 2})["job"]
                aq = archive.ok("submit", id="arch-q",
                                work={"class": "scan", "units": 1, "effort": 32, "seed": 3})["job"]

                started = time.time()
                drain = api(http, "/drain", "POST",
                            {"deadline_ms": 3000, "linger_ms": 800})
                assert drain["draining"] is True and drain["phase"] == "grace", drain
                assert drain["queued_canceled"] == 3, drain

                # Queued jobs have explicit terminal states on the old connections.
                for client, job_id in ((studio, "queue-1"), (studio, "queue-2"), (archive, "arch-q")):
                    job = client.ok("job", id=job_id)
                    assert job["state"] == "canceled" and job["reason"] == "drain_queued", job
                    waited = client.ok("wait", id=job_id, wait_ms=1000)
                    assert waited["state"] == "canceled", waited

                # No new sessions or submissions are accepted once draining.
                check_new_hello_refused(tcp)
                late = studio.request("submit", id="late-job",
                                      work={"class": "scan", "units": 1, "effort": 32, "seed": 9})
                assert late["ok"] is False and late["error"]["code"] == "draining", late

                # Existing leases are not killed at drain entry.
                time.sleep(0.4)
                still_running = studio.ok("job", id="victim-long")
                assert still_running["state"] in ("running", "canceling"), still_running

                # The grace lease completes before the deadline and its result
                # and artifact are still reachable on the old connection/HTTP.
                grace_done = wait_state(studio, "grace-ok", {"succeeded"}, timeout=8)
                assert grace_done["serial"] == grace["serial"], (grace_done, grace)
                assert grace_done["progress"]["units"] == MEDIUM_GRACE["units"]
                artifact = api(http, "/jobs/studio/grace-ok/artifact")
                verify_artifact_bytes(artifact, grace_done)
                via_wait = studio.ok("wait", id="grace-ok", wait_ms=3000)
                assert via_wait["state"] == "succeeded"
                assert via_wait["artifact"]["sha256"] == grace_done["artifact"]["sha256"]

                # The overtime lease is terminated at the deadline with a
                # queryable terminal state and no published partial artifact.
                victim_done = wait_state(studio, "victim-long", {"canceled"}, timeout=12)
                assert victim_done["reason"] == "drain_deadline", victim_done
                assert time.time() - started >= 2.5, "deadline was not honored"

                complete = poll_drain_complete(http, timeout=10)
                assert complete["forced_canceled"] >= 1, complete

                events = api(http, "/events?limit=400")["items"]
                kinds = {event["kind"] for event in events}
                assert {"drain_started", "drain_deadline", "drain_complete"} <= kinds, kinds

                assert_directory_clean(
                    directory,
                    killed_serials=[victim["serial"], q1["serial"], q2["serial"], aq["serial"]],
                    kept_serials=[grace["serial"]],
                )
                inspect_artifact(binary, directory, grace["serial"])

            return_code = process.wait(timeout=20)
            assert return_code == 0, f"node exit code {return_code}: {process.stderr.read()}"
            assert_directory_clean(
                directory,
                killed_serials=[victim["serial"]],
                kept_serials=[grace["serial"]],
            )
            inspect_artifact(binary, directory, grace["serial"])
            return {
                "scenario": "deadline",
                "grace_serial": grace["serial"],
                "victim_serial": victim["serial"],
                "drain": complete,
                "exit_code": return_code,
            }
        finally:
            stop_node(process)


def scenario_early_close(binary):
    with tempfile.TemporaryDirectory(prefix="qc-drain-early-") as temp:
        process, node = start_node(binary, temp)
        try:
            http, tcp, directory = node["http"], node["tcp"], node["directory"]
            assert install_caps(http, 1, parallel=1, studio_active=1, interactive_active=1) == 2

            with Client(tcp, "studio") as studio:
                fast = studio.ok("submit", id="fast-grace",
                                 work={"class": "interactive", "units": 128, "effort": 4096, "seed": 5})["job"]
                wait_state(studio, "fast-grace", {"running"}, timeout=5)
                q1 = studio.ok("submit", id="early-q1", work=TINY)["job"]
                q2 = studio.ok("submit", id="early-q2", work=TINY)["job"]

                started = time.time()
                drain = api(http, "/drain", "POST", {"deadline_ms": 10000, "linger_ms": 150})
                assert drain["queued_canceled"] == 2, drain
                qjob = studio.ok("job", id="early-q1")
                assert qjob["state"] == "canceled" and qjob["reason"] == "drain_queued", qjob

                fast_done = wait_state(studio, "fast-grace", {"succeeded"}, timeout=8)
                assert fast_done["serial"] == fast["serial"]
                artifact = api(http, "/jobs/studio/fast-grace/artifact")
                verify_artifact_bytes(artifact, fast_done)
                complete = poll_drain_complete(http, timeout=8)
                assert complete["phase"] == "complete" and complete["forced_canceled"] == 0, complete

            return_code = process.wait(timeout=10)
            elapsed = time.time() - started
            assert return_code == 0, return_code
            assert elapsed < 8, f"drain waited {elapsed:.2f}s despite idle leases"
            assert_directory_clean(directory, killed_serials=[q1["serial"], q2["serial"]],
                                   kept_serials=[fast["serial"]])
            inspect_artifact(binary, directory, fast["serial"])
            return {"scenario": "early-close", "elapsed_s": round(elapsed, 3), "exit_code": return_code}
        finally:
            stop_node(process)


def scenario_cli(binary):
    with tempfile.TemporaryDirectory(prefix="qc-drain-cli-") as temp:
        process, node = start_node(binary, temp)
        try:
            http, tcp, directory = node["http"], node["tcp"], node["directory"]
            # One workstation: the long victim holds it, so cli-q stays queued
            # until the drain terminalizes it.
            assert install_caps(http, 1, parallel=1, studio_active=1, interactive_active=1) == 2
            with Client(tcp, "studio") as studio:
                victim = studio.ok("submit", id="cli-victim", work=LONG_VICTIM)["job"]
                wait_state(studio, "cli-victim", {"running"}, timeout=5)
                queued = studio.ok("submit", id="cli-q", work=TINY)["job"]
                qstate = studio.ok("job", id="cli-q")
                assert qstate["state"] == "queued", qstate

                cli = subprocess.Popen(
                    [binary, "drain", "-http", http, "-deadline", "800ms", "-linger", "100ms",
                     "-timeout", "20s"],
                    stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
                )
                qjob = wait_state(studio, "cli-q", {"canceled"}, timeout=6)
                assert qjob["reason"] == "drain_queued", qjob
                vjob = wait_state(studio, "cli-victim", {"canceled"}, timeout=10)
                assert vjob["reason"] == "drain_deadline", vjob

                cli_out, cli_err = cli.communicate(timeout=25)
                assert cli.returncode == 0, f"drain CLI failed ({cli.returncode}): {cli_err}"
                report = json.loads(cli_out)
                assert report["phase"] == "complete", report
                assert report["queued_canceled"] == 1 and report["forced_canceled"] == 1, report

                return_code = process.wait(timeout=10)
                assert return_code == 0, f"node exit {return_code}"
                assert_directory_clean(directory, killed_serials=[victim["serial"], queued["serial"]],
                                       kept_serials=[])
            return {"scenario": "cli", "cli_report": report, "exit_code": return_code}
        finally:
            stop_node(process)


def main(binary):
    results = [
        scenario_deadline_drain(binary),
        scenario_early_close(binary),
        scenario_cli(binary),
    ]
    print(json.dumps({"drain_check": "ok", "scenarios": results}, indent=2))


if __name__ == "__main__":
    main(sys.argv[1])
