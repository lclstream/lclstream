import json
import socketserver
import subprocess
import sys
import threading
import time

from lclstream.clockskew import measure


class Ping(socketserver.StreamRequestHandler):
    """Same wire protocol as benchmarks/scripts/collector.py's ping mode,
    with a clock running `skew` seconds ahead."""
    skew = 0.0

    def handle(self):
        self.rfile.readline()  # {"op": "ping"}
        for _ in iter(self.rfile.readline, b""):
            self.wfile.write(b'{"t": %.9f}\n' % (time.time() + self.skew))


def serve(skew):
    handler = type("H", (Ping,), {"skew": skew})
    srv = socketserver.ThreadingTCPServer(("127.0.0.1", 0), handler)
    srv.daemon_threads = True
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    return srv


def test_measure_recovers_offset():
    srv = serve(0.5)
    try:
        r = measure("127.0.0.1", srv.server_address[1], 50)
    finally:
        srv.shutdown()
    assert abs(r["offset"] - 0.5) < max(r["bound"], 1e-3) + 1e-3
    assert r["n"] == 50 and r["rtt_min"] <= r["rtt_median"]


def test_module_cli(tmpdir):
    srv = serve(0.0)
    out = tmpdir / "clock.json"
    try:
        p = subprocess.run(
            [sys.executable, "-m", "lclstream.clockskew",
             f"127.0.0.1:{srv.server_address[1]}", "--name", "t", "--n", "20",
             "--out", str(out)],
            capture_output=True, text=True, check=True)
    finally:
        srv.shutdown()
    rec = json.loads(p.stdout)
    assert rec == json.loads(out.read())
    assert rec["host"] == "t" and abs(rec["offset"]) < 1e-2
