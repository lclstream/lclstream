"""Measure this host's clock offset relative to a timing collector's clock.

    python -m lclstream.clockskew HOST:PORT --name NAME [--n 200] [--out FILE]

The collector is benchmarks/scripts/collector.py in developerdocs: after a
first line {"op": "ping"} it answers every line with {"t": time.time()}.
offset = server_time - (t0 + t1)/2, taken from the sample with the smallest
round trip; bound = rtt_min/2.  Add `offset` to a local timestamp to get
reference-clock time.  The bound assumes a symmetric path.  Prints one JSON
line (also written to --out).  Standard library only.
"""
import argparse
import json
import socket
import time
from typing import Any, Optional, Sequence


def measure(host: str, port: int, n: int = 200) -> dict[str, Any]:
    """Ping the collector n times; return offset, bound and round-trip stats."""
    samples = []
    with socket.create_connection((host, port), timeout=10) as s:
        s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        f = s.makefile("rwb", buffering=0)
        f.write(b'{"op": "ping"}\n')  # selects ping mode; not answered
        for _ in range(n):
            t0 = time.time()
            f.write(b"x\n")
            line = f.readline()
            t1 = time.time()
            if not line:
                raise ConnectionError("collector closed the connection")
            if "t" not in (reply := json.loads(line)):
                raise ValueError(reply)
            samples.append((t1 - t0, reply["t"] - (t0 + t1) / 2))
    rtt, offset = min(samples)
    rtts = sorted(r for r, _ in samples)
    return {
        "offset": offset,
        "bound": rtt / 2,
        "rtt_min": rtt,
        "rtt_median": rtts[len(rtts) // 2],
        "n": len(samples),
    }


def main(argv: Optional[Sequence[str]] = None) -> None:
    p = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    p.add_argument("server", help="HOST:PORT of collector.py")
    p.add_argument("--name", required=True, help="name of this host in results")
    p.add_argument("--n", type=int, default=200)
    p.add_argument("--out")
    args = p.parse_args(argv)
    host, _, port = args.server.rpartition(":")
    res = measure(host, int(port), args.n)
    res.update(host=args.name, measured_at=time.time(), server=args.server)
    text = json.dumps(res)
    print(text)
    if args.out:
        with open(args.out, "w") as f:
            f.write(text + "\n")


if __name__ == "__main__":
    main()
