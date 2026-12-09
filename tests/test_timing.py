import json
import subprocess
import sys
import tarfile
import time

from test_sendrecv import gen_data


def records(path):
    return [json.loads(x) for x in open(path)]


def test_timing_push_pull(tmpdir):
    """ push --timing and pull --timing record matching totals. """
    inp = tmpdir / "input"
    fnames = gen_data(inp, 20, 4096)
    addr = "tcp://127.0.0.1:50401"
    pull_t = str(tmpdir / "pull.jsonl")
    push_t = str(tmpdir / "push.jsonl")

    with open(tmpdir / "out.tar", "wb") as out:
        puller = subprocess.Popen(
            [sys.executable, "-c",
             "from lclstream.lclstream import app; app()",
             "pull", "-q", "-l", addr, "--timing", pull_t],
            stdout=out)
        time.sleep(1)
        subprocess.run(
            [sys.executable, "-c",
             "from lclstream.lclstream import app; app()",
             "push", "-n", "1", "--addr", addr, "--timing", push_t] + fnames,
            check=True)
        assert puller.wait(timeout=30) == 0

    with tarfile.open(tmpdir / "out.tar") as tar:
        assert len(tar.getnames()) == 20

    for path, ev, src in [(pull_t, "rx", "consumer"), (push_t, "tx", "producer")]:
        recs = records(path)
        assert [r["ev"] for r in recs if r["ev"] != ev] == ["start", "stop", "exit"]
        data = [r for r in recs if r["ev"] == ev]
        assert sum(r["bytes"] for r in data) == 20 * 4096
        assert sum(r["n"] for r in data) == 20
        assert all(r["src"] == src for r in recs)
        stop = [r for r in recs if r["ev"] == "stop"][0]
        assert stop["status"] == "ok"
        # timestamps are non-decreasing and exit is last
        ts = [r["ts"] for r in recs]
        assert ts == sorted(ts)
        assert recs[-1]["ev"] == "exit"
