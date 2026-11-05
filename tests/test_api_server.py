"""The API under a real server and concurrent clients.

Regression test for a bug the test client couldn't reproduce: the per-request database
connection was opened by a FastAPI dependency and closed in its teardown, and FastAPI may run
those two steps on different worker threads. SQLite connections refuse to be used from a
thread other than the one that created them, so about one request in 20–40 failed with a
500 when the close landed on another thread. Concurrent clients against a real server make
those thread switches common, so this test fails reliably on the old code.
"""

import json
import socket
import subprocess
import sys
import time
import urllib.error
import urllib.request
from collections import Counter
from concurrent.futures import ThreadPoolExecutor

import pytest

from jobrunner import JobStore


def _free_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


@pytest.fixture
def server(tmp_path):
    db = tmp_path / "jobs.db"
    JobStore.open(db, create=True).close()
    port = _free_port()
    proc = subprocess.Popen([sys.executable, "-m", "jobrunner.cli", "serve", str(db), "--port", str(port)],
                            stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True)
    base = f"http://127.0.0.1:{port}"
    deadline = time.monotonic() + 30
    while True:
        try:
            urllib.request.urlopen(f"{base}/stats", timeout=1).close()
            break
        except OSError:
            assert proc.poll() is None, proc.stderr.read()
            assert time.monotonic() < deadline, "server never started"
            time.sleep(0.05)
    yield base, proc
    proc.terminate()
    proc.wait(timeout=10)


def _request(base, method, path, body=None, key=None):
    headers = {"content-type": "application/json"}
    if key:
        headers["Idempotency-Key"] = key
    data = json.dumps(body).encode() if body is not None else None
    request = urllib.request.Request(base + path, data=data, method=method, headers=headers)
    try:
        with urllib.request.urlopen(request, timeout=10) as response:
            return response.status
    except urllib.error.HTTPError as exc:
        return exc.code


def test_concurrent_requests_never_fail_with_500(server):
    base, proc = server

    def client(n):
        codes = []
        for i in range(40):
            key = f"c{n}-{i}"
            codes.append(_request(base, "POST", "/jobs", {"kind": "sleep", "payload": {"seconds": 0}}, key))
            codes.append(_request(base, "POST", "/jobs", {"kind": "sleep", "payload": {"seconds": 0}}, key))
            codes.append(_request(base, "POST", "/jobs", {"kind": "sleep", "payload": {"seconds": 9}}, key))
            codes.append(_request(base, "GET", f"/jobs/{1 + (i % 5)}"))
        return codes

    with ThreadPoolExecutor(max_workers=8) as pool:
        codes = Counter(code for result in pool.map(client, range(8)) for code in result)

    proc.terminate()
    errors = proc.communicate(timeout=10)[1]
    assert codes[500] == 0, f"{codes[500]} requests failed; server log:\n{errors[-2000:]}"
    assert codes == Counter({201: 320, 200: 320 + 320, 409: 320})  # 320 GETs return 200 too
