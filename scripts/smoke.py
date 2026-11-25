"""Public smoke check against a fresh, ordinary QueueChisel process."""

import copy
import hashlib
import json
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
        self.socket = socket.create_connection((host, int(port)), timeout=4)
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
        self.input.close()
        self.socket.close()

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()


def api(address, endpoint, method="GET", data=None):
    raw = None if data is None else json.dumps(data).encode()
    request = urllib.request.Request(address + endpoint, data=raw, method=method)
    with urllib.request.urlopen(request, timeout=4) as response:
        payload = response.read()
        if response.headers.get_content_type() == "application/json":
            return json.loads(payload)
        return payload


def assert_artifact(address, client, tenant, ident, spec):
    receipt = client.ok("submit", id=ident, work=spec)["job"]
    terminal = client.ok("wait", id=ident, wait_ms=3000)
    assert terminal["state"] == "succeeded", terminal
    assert terminal["serial"] == receipt["serial"]
    assert terminal["progress"]["units"] == spec["units"]
    artifact = api(address, f"/jobs/{tenant}/{ident}/artifact")
    assert len(artifact) == terminal["artifact"]["size"]
    assert hashlib.sha256(artifact).hexdigest() == terminal["artifact"]["sha256"]
    assert artifact[:5] == b"QCHA\x01"
    assert hashlib.sha256(artifact[40:-32]).digest() == artifact[-32:]
    return terminal


def check(binary, node):
    address = node["http"]
    early = api(address, "/process")
    assert early["pid"] == node["pid"] and early["kernel"]["start_ticks"] > 0, early
    first = {"class": "interactive", "units": 2, "effort": 31, "seed": 47}
    render = {"class": "render", "units": 12, "effort": 4096, "seed": 54}
    scan = {"class": "scan", "units": 6, "effort": 1234, "seed": 77}
    with Client(node["tcp"], "studio") as studio, Client(node["tcp"], "archive") as archive:
        assert studio.session["session"] != archive.session["session"]
        status = api(address, "/policy")
        patch = copy.deepcopy(status["config"])
        patch["tenants"]["archive"]["active"] = 0
        preview = api(address, "/policy/preview", "POST", {"expected": 1, "config": patch})
        assert preview["based_on"] == 1 and preview["predicted"] == 2, preview
        assert api(address, "/policy")["version"] == 1
        api(address, "/policy", "PUT", {"expected": 1, "config": patch})
        blocked = archive.ok("submit", id="backfill", work=scan)["job"]
        assert archive.ok("job", id="backfill")["state"] == "queued"
        front = assert_artifact(address, studio, "studio", "preview", first)
        written = assert_artifact(address, studio, "studio", "render", render)
        assert written["progress"]["wrote_bytes"] == 49152
        patch["tenants"]["archive"]["active"] = 1
        current = api(address, "/policy", "PUT", {"expected": 2, "config": patch})
        assert current["current"]["version"] == 3
        try:
            api(address, "/policy", "PUT", {"expected": 2, "config": patch})
        except urllib.error.HTTPError as exc:
            with exc:
                assert exc.code == 409 and json.load(exc)["revision"] == 3
        else:
            raise AssertionError("stale replacement was accepted")
        result = archive.ok("wait", id="backfill", wait_ms=3000)
        assert result["state"] == "succeeded" and result["serial"] == blocked["serial"]
        assert result["accepted_revision"] == 2 and result["lease_revision"] == 3
        assert studio.ok("ping")["session"] == studio.session["session"]
        pong = archive.ok("ping")
        assert pong["session"] == archive.session["session"] and pong["revision"] == 3
        duplicate = studio.ok("submit", id="preview", work=first)
        assert duplicate["duplicate"] and duplicate["job"]["serial"] == front["serial"]
        jobs = studio.ok("list", limit=1)
        assert jobs["more"] and len(jobs["jobs"]) == 1
        reused = studio.ok("list", after=jobs["next"], limit=1)
        assert reused["jobs"][0]["id"] == "render"
        metrics = api(address, "/metrics?sessions=1")
        assert metrics["ledger"]["node_total"]["succeeded"] == 3
        assert metrics["ledger"]["connections"]["current"] == 2
        file = pathlib.Path(node["directory"], f"{written['serial']}.qca")
        inspection = json.loads(subprocess.check_output([binary, "inspect", str(file)]))
        assert inspection["header"]["serial"] == written["serial"]
    late = api(address, "/process")
    assert late["instance"] == early["instance"]
    assert late["kernel"]["read_syscalls"] >= early["kernel"]["read_syscalls"]
    print(json.dumps({"pid": node["pid"], "revision": 3, "completed": 3,
                      "render_sha": written["artifact"]["sha256"],
                      "cpu_ticks": late["kernel"]["user_ticks"] + late["kernel"]["system_ticks"]}))


def main(binary):
    with tempfile.TemporaryDirectory(prefix="qc-smoke-") as temp:
        command = [binary, "serve", "-tcp", "127.0.0.1:0", "-http", "127.0.0.1:0", "-data", temp]
        with subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                              text=True) as process:
            try:
                node = json.loads(process.stdout.readline())
                assert process.poll() is None
                check(binary, node)
            finally:
                process.terminate()
                try:
                    _, stderr = process.communicate(timeout=12)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.communicate()
                    raise
                if process.returncode:
                    raise RuntimeError(f"unexpected exit {process.returncode}: {stderr}")


if __name__ == "__main__":
    main(sys.argv[1])
