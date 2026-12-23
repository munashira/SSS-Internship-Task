"""The documented one-command startup really works (real process, real HTTP)."""
import json
import os
import socket
import subprocess
import sys
import time
import urllib.request
from pathlib import Path

import pytest

pytestmark = pytest.mark.integration
ROOT = Path(__file__).resolve().parent.parent


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def call(port, method, path, body=None, headers=None):
    req = urllib.request.Request(f"http://127.0.0.1:{port}{path}", method=method, data=json.dumps(body).encode() if body else None,
                                 headers={"Authorization": "Bearer demo-api-key-change-me", "Content-Type": "application/json", **(headers or {})})
    try:
        with urllib.request.urlopen(req, timeout=5) as r:
            return r.status, json.loads(r.read() or b"{}")
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read() or b"{}")


def test_demo_mode_starts_serves_and_completes_a_run(tmp_path):
    port = free_port()
    env = {**os.environ, "SSS_DB_PATH": str(tmp_path / "demo.db"), "SSS_TICK_INTERVAL": "0.1", "PYTHONUNBUFFERED": "1"}
    proc = subprocess.Popen([sys.executable, "-m", "sss", "--demo", "--port", str(port)], cwd=ROOT, env=env,
                            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    try:
        for _ in range(100):
            try:
                if call(port, "GET", "/ready")[0] == 200:
                    break
            except Exception:
                time.sleep(0.1)
        else:
            pytest.fail("service did not become ready")
        body = json.loads((ROOT / "fixtures/synthetic/request_hourly_linux.json").read_text())
        status, created = call(port, "POST", "/v1/schedules", body)
        assert status == 201
        status, run = call(port, "POST", f"/v1/schedules/{created['schedule_id']}/runs", None, {"Idempotency-Key": "startup-test"})
        assert status == 202
        for _ in range(50):
            _, got = call(port, "GET", f"/v1/runs/{run['run_id']}")
            if got["status"] == "COMPLETED":
                break
            time.sleep(0.1)
        assert got["status"] == "COMPLETED" and got["counts"]["checked"] == 120
        assert call(port, "GET", "/v1/runs", headers={"Authorization": "Bearer nope-nope-nope-nope"})[0] == 401
    finally:
        proc.terminate()
        out = proc.communicate(timeout=15)[0]
    assert "demo-api-key-change-me" not in out.replace("Authorization: Bearer demo-api-key-change-me", "")  # only the demo banner may show it
    assert "SYNTHETIC" in out
