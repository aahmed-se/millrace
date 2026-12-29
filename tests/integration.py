"""Loopback cluster tests. All child processes, databases and state are disposable."""
from __future__ import annotations

import contextlib
import json
import os
import random
from pathlib import Path
import socket
import subprocess as sp
import sys
import tempfile
import time

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "examples"))
from launchers import launcher

BIN = ROOT / ".build/millrace"
HOST = "127.0.0.1"
ENV = {k: v for k, v in os.environ.items() if k not in (
    "OXIA_ADDR", "OXIA_NAMESPACE", "OXIA_LEADERS", "MILLRACE_OXIA_CLIENT",
    "MILLRACE_OBJECT_BASE", "MILLRACE_OBJECT_SIGNER", "MILLRACE_OBJECT_TEST_PORT",
    "MILLRACE_OBJECT_CLIENT", "MILLRACE_KV_DIR")}
ENV.update(PYTHONPATH=str(ROOT / "sdk/python"), PYTHONDONTWRITEBYTECODE="1")


def port():
    with socket.socket() as sock:
        sock.bind((HOST, 0))
        return sock.getsockname()[1]


def stop(p):
    if p.poll() is None:
        p.terminate()
        try:
            p.wait(timeout=5)
        except sp.TimeoutExpired:
            p.kill()
            p.wait()


@contextlib.contextmanager
def service(cmd, number):
    with tempfile.TemporaryFile() as log:
        p = sp.Popen(cmd, cwd=ROOT, env=ENV, stdout=log, stderr=log)
        try:
            deadline = time.monotonic() + 12
            while time.monotonic() < deadline and p.poll() is None:
                try:
                    with socket.create_connection((HOST, number), timeout=.1):
                        break
                except OSError:
                    time.sleep(.03)
            else:
                raise RuntimeError(f"startup failed: {cmd}")
            yield p
        except BaseException:
            log.seek(0)
            print(log.read(2048).decode(errors="replace"), file=sys.stderr)
            raise
        finally:
            stop(p)


def rows(data):
    return "".join(json.dumps(b, ensure_ascii=False) + "\n" for b in data)


class Job:
    def __init__(self, root, spec, env=ENV):
        self.root = Path(root)
        self.path = self.root / "job.json"
        self.spec, self.env = spec, env
        self.save()

    def save(self):
        self.path.write_text(json.dumps(self.spec))

    def cmd(self, verb="run"):
        return [BIN, verb, self.path, self.root / "state"]

    def run(self, *data, error=None, verb="run", extra=None):
        r = sp.run(self.cmd(verb), input=rows(data), capture_output=True, text=True,
                   timeout=25, env=self.env, cwd=ROOT)
        if error:
            assert r.returncode == 1 and error in r.stderr, (r.returncode, error, r.stderr)
            return
        assert r.returncode == 0, (r.returncode, r.stderr, r.stdout[:256])
        if extra:
            assert extra in r.stderr, r.stderr
        return [json.loads(line) for line in r.stdout.splitlines()]

    def inspect(self):
        return self.run(verb="inspect")[0]


def batch(offset, watermark, *events):
    return dict(offset=offset, watermark=watermark,
                events=[dict(key=k, ts=t, value=v) for k, t, v in events])


def cluster(root, stack, language="python"):
    ports = []
    while len(ports) < 4:
        n = port()
        if n not in ports:
            ports.append(n)
    addrs = [f"{HOST}:{p}" for p in ports]
    procs = [stack.enter_context(service([BIN, "worker", addr], n))
             for addr, n in zip(addrs[:2], ports[:2])]
    for operation, n in zip(("normalize", "scale"), ports[2:]):
        cmd = launcher(language, operation)
        procs.append(stack.enter_context(service([*cmd, HOST, str(n)], n)))
    spec = json.loads((ROOT / "examples/jobs/cluster.json").read_text())
    spec["workers"] = addrs[:2]
    for stage, addr in zip(spec["stages"], addrs[2:]):
        stage["runtime"] = language.title()
        stage["replicas"] = [addr]
    return Job(root, spec), procs


def distributed_test():
    with tempfile.TemporaryDirectory() as root, contextlib.ExitStack() as stack:
        job, (one, two, normalizer, scaler) = cluster(root, stack)
        job.spec["stages"][1]["runtime"] = "Java"
        job.save()
        job.run(error="one language per pipeline")
        job.spec["stages"][1]["runtime"] = "Python"
        job.save()
        a = batch(1, 500, (" A ", 10, 3), ("b", 400, 5), ("A", 0, -1), ("É", 1000, 8))
        b = batch(2, 1000, ("a", 5, 2), ("b", 800, 1))
        c = batch(3, 2000, ("a", 999, 1))
        first, = job.run(a)
        assert first["open_count"] == 3 and first["filtered"] == 1, first
        assert job.inspect()["batch"] == a
        stop(one)
        second, = job.run(b, extra="connect failed")
        assert {w["key"]: (w["sum"], w["count"]) for w in second["closed"]} == {
            "a": (50, 2), "b": (60, 2)}, second
        stop(two)
        job.run(c, error="no reducer")
        assert job.inspect()["batch"] == b
        # Reassign every shard and reload from the last committed state.
        replacement = port()
        addr = f"{HOST}:{replacement}"
        stack.enter_context(service([BIN, "worker", addr], replacement))
        job.spec["workers"] = [addr]
        job.save()
        third, = job.run(c)
        assert third["closed"] == [dict(key="é", start=1000, end=2000, count=1, sum=80)], third
        assert third["late"] == [dict(key="a", ts=999, value=10)]
        stop(scaler)
        stop(normalizer)
        assert job.run(c) == [third]
        job.run(batch(4, 2000, ("x", 2050, 42)), error="stage normalize failed")
        assert job.inspect()["batch"] == c
        print("PASS two Python operators → two Blood workers, failover, rescale, late output, replay")


def local_test():
    with tempfile.TemporaryDirectory() as root:
        spec = json.loads((ROOT / "examples/jobs/local.json").read_text())
        job = Job(root, spec)
        a = batch(1, 100, ("a", 11, 4))
        b = batch(2, 1000, ("a", 4, 3))
        x, repeat, y = job.run(a, a, b)
        assert x == repeat and y["closed"][0]["sum"] == 7
        for data, err in [
            (batch(2, 1000), "different input"),
            (batch(4, 2000), "expected offset"),
            (batch(3, 99), "regressing"),
            (batch(3, 1000, ("bad\trow", 1, 7)), "control character"),
            (batch(3, 1000, ("x", 1000, 2**63 - 1), ("x", 1000, 1)), "overflow"),
            (batch(3, 1000, *(("x", 1001, 1) for _ in range(8193))), "8192 events"),
        ]:
            job.run(data, error=err)
        assert job.inspect()["batch"] == b
        job.spec["labels"] = [dict(operator="@input", name="Raw input", stream="events"),
                              dict(operator="@window", name="Totals", stream="results")]
        job.save()
        assert job.run(b) == [y]  # Presentation metadata leaves the durable plan intact.
        job.spec["labels"][1]["stream"] = "events"
        job.save()
        job.run(b, error="duplicate output stream")
        for labels, reason in [
            ([dict(operator="@sink", name="Missing")], "unknown operator"),
            ([dict(operator="missing", stream="orders")], "unknown operator"),
            ([dict(operator="@input", name="x" * 65)], "invalid or duplicate operator label"),
            ([dict(operator="@input", name="raw"), dict(operator="@input", stream="raw")],
             "invalid or duplicate operator label"),
        ]:
            job.spec["labels"] = labels
            job.save()
            job.run(b, error=reason)
        job.spec.pop("labels")
        job.spec["revision"] = "v2"
        job.save()
        job.run(b, error="job semantics changed")
        job.spec["revision"] = "v1"
        job.save()
        (job.root / "state/quickstart/latest").write_text("{")
        job.run(b, error="corrupt checkpoint")
        print("PASS replay, offset gaps, watermark regression, schema, limits, overflow and corrupt state")


def crash_test():
    with tempfile.TemporaryDirectory() as root:
        spec = json.loads((ROOT / "examples/jobs/local.json").read_text())
        job = Job(root, spec)
        data = batch(1, 1000, *((f"k{i}", 1, i) for i in range(4096)))
        p = sp.Popen(job.cmd(), stdin=sp.PIPE, stdout=sp.PIPE, stderr=sp.PIPE, text=True, env=ENV)
        try:
            # Do not drain the receipt. Wait for the atomic file publication and lose the caller ACK.
            p.stdin.write(rows([data]))
            p.stdin.flush()
            checkpoint = job.root / "state/quickstart/latest"
            deadline = time.monotonic() + 8
            while not checkpoint.exists() and time.monotonic() < deadline:
                if p.poll() is not None:
                    raise RuntimeError(p.stderr.read(500))
                time.sleep(.01)
            assert checkpoint.exists()
            job.run(data, error="local writer already active")
            p.kill()
            p.wait(timeout=5)
        finally:
            stop(p)
        expected = json.loads(checkpoint.read_text())["receipt"]
        assert len(expected["closed"]) == 4096
        replay, = job.run(data)
        assert replay == expected and job.inspect()["open"] == []
        print("PASS single writer lock and SIGKILL after commit with unread receipt, 4096 keys")


def reference_test():
    # A separate sequential oracle. Membership is based on the previous frontier.
    rng = random.Random(1234)
    with tempfile.TemporaryDirectory() as root, contextlib.ExitStack() as stack:
        job, _ = cluster(root, stack)
        pending = {}
        previous = 0
        data = []
        expected = []
        for offset in range(1, 34):
            mark = 20000 if offset == 33 else 350 * offset
            events = [(rng.choice(["A", "a", "β", "b"]), rng.randrange(max(0, previous - 1200), previous + 1250),
                       rng.randrange(-2, 11)) for _ in range(0 if offset == 33 else 36)]
            data.append(batch(offset, mark, *events))
            late, closed, filtered = [], [], 0
            for key, ts, value in events:
                if value < 0:
                    filtered += 1
                    continue
                key, value = key.casefold(), 10 * value
                end = 1000 * (ts // 1000 + 1)
                if end <= previous:
                    late.append((key, ts, value))
                else:
                    pending.setdefault((key, end), []).append(value)
            for key, end in list(pending):
                if end <= mark:
                    vals = pending.pop((key, end))
                    closed.append((key, end-1000, end, len(vals), sum(vals)))
            expected.append((sorted(closed), sorted(late), filtered, len(pending)))
            previous = mark
        actual = job.run(*data[:16])
        job.spec["workers"].reverse()
        job.save()
        actual += job.run(*data[16:])
        assert len(actual) == len(expected)
        for i, result in enumerate(actual):
            done = [(w["key"], w["start"], w["end"], w["count"], w["sum"]) for w in result["closed"]]
            late = [(e["key"], e["ts"], e["value"]) for e in result["late"]]
            assert result["offset"] == i + 1
            assert (sorted(done), sorted(late), result["filtered"], result["open_count"]) == expected[i]
        assert job.inspect()["open"] == []
        print("PASS 33 batches against independent oracle across restart and shard reassignment")


def deadline_test():
    with tempfile.TemporaryDirectory() as root, socket.socket() as stalled:
        stalled.bind((HOST, 0))
        stalled.listen()
        spec = json.loads((ROOT / "examples/jobs/local.json").read_text())
        spec["workers"] = [f"{HOST}:{stalled.getsockname()[1]}", "local"]
        spec["shards"] = 1
        job = Job(root, spec)
        reply, = job.run(batch(1, 1000, ("x", 0, 5)), extra="deadline")
        assert reply["closed"][0]["sum"] == 5
        print("PASS stalled reducer deadline and fallback")


if __name__ == "__main__":
    local_test()
    crash_test()
    distributed_test()
    reference_test()
    deadline_test()
