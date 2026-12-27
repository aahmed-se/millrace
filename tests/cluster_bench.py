"""One slot and one acknowledged job. Measure the coordinator, excluding enqueue and polling."""
from contextlib import ExitStack
import json
import os
from pathlib import Path
from statistics import median
import subprocess as sp
import sys
from tempfile import TemporaryDirectory
import time

from integration import BIN, ENV, HOST, ROOT, port, service, stop

sys.path.insert(0, str(ROOT / "examples"))
from live import descriptor

WARMUP, SAMPLES, SIZE = 5, 30, 256


def wait_until(fn):
    deadline = time.monotonic() + 20
    while time.monotonic() < deadline:
        item = fn()
        if item:
            return item
        time.sleep(.01)
    raise TimeoutError("timed out waiting for cluster progress")


def benchmark(root, stack):
    addr = f"{HOST}:{port()}"
    env = dict(ENV, OXIA_ADDR=addr, OXIA_NAMESPACE="default", OXIA_LEADERS="",
               MILLRACE_OXIA_CLIENT=os.environ["OXIA_BLOOD"], MILLRACE_PREVIEW="0")
    stack.enter_context(service([os.environ["OXIA_BIN"], "standalone", "--public-addr", addr,
        "--metrics-addr", f"{HOST}:0", "--data-dir", root / "db", "--wal-dir", root / "wal",
        "--log-level", "error", "--shards", "4"], int(addr.split(":")[1])))

    def command(*args, data=""):
        return sp.check_output([BIN, *args], env=env, input=data, text=True, timeout=20)

    def status():
        return json.loads(command("cluster", "bench"))

    job = descriptor(stack, root, ["local"], "python", replicas=3)
    agent = sp.Popen([BIN, "agent", "bench", root, "node", f"{HOST}:{port()}", "1"], env=env)
    stack.callback(stop, agent)
    wait_until(lambda: status()["nodes"])
    command("submit", "bench", root, job)
    placement = status()["jobs"][0]
    base = root / "bench" / job.stem
    sample = base / f'monitor-{placement["epoch"]}.json'

    def latest(offset):
        if not sample.exists():
            return None
        s = json.loads(sample.read_text())
        return s if s["offset"] == offset and not s["unacked"] and s["trace"] else None

    results = []
    for seq in range(1, WARMUP + SAMPLES + 1):
        end = seq * 5000
        batch = dict(offset=seq, watermark=end, events=[
            dict(key=f"region-{i%4}/shop-{i}/10", ts=end-1, value=1000) for i in range(SIZE)])
        command("enqueue", "bench", root, job.stem, data=json.dumps(batch) + "\n")
        s = wait_until(lambda: latest(seq))
        assert s["last_closed"] == 4 and s["last_input"] == SIZE
        if seq > WARMUP:
            timings = dict(s["timing"])
            timings["operators_us"] = sum(t["elapsed_us"] for t in s["trace"])
            timings["window_us"] = s["window_us"]
            timings["other_us"] = s["elapsed_us"] - sum(timings.values())
            timings["total_us"] = s["elapsed_us"]
            results.append(timings)
    total = sum(row["total_us"] for row in results)
    print(f"{SAMPLES} measured batches x {SIZE} events, checkout journal, one active replica per stage")
    for key in results[0]:
        us = [row[key] for row in results]
        print(f"{key[:-3]:12s} median {median(us)/1000:6.2f} ms   {sum(us)*100/total:5.1f}% of elapsed")
    view = status()
    raw = sp.check_output([env["MILLRACE_OXIA_CLIENT"], "get", "/millrace/v1/clusters/bench"], env=env, timeout=12)
    board = json.loads(json.loads(raw)["text"])
    job_bytes = len(json.dumps(board["jobs"][0], separators=(",", ":")).encode())
    print(f'Control record {view["board_bytes"]}/{view["board_limit"]} bytes, job {job_bytes} bytes')
    print(f'Files after {WARMUP+SAMPLES} batches: {len(list(base.glob("snap-*")))} immutable snapshots')


if __name__ == "__main__":
    with TemporaryDirectory(prefix="millrace-bench-") as tmp, ExitStack() as stack:
        benchmark(Path(tmp), stack)
