"""Single-client, closed-loop measurement with durable local commits on every batch."""
import contextlib
import json
import math
import statistics
import subprocess as sp
import tempfile
import time

from pathlib import Path
from delivery import journal
from integration import HOST, batch, cluster, port, stop

SIZE, WARMUP, SAMPLES = 1024, 8, 50


def measure(job, label, factor):
    latencies = []
    p = sp.Popen(job.cmd(), stdin=sp.PIPE, stdout=sp.PIPE, env=job.env)
    try:
        for offset in range(1, WARMUP + SAMPLES + 1):
            end = offset * 1000
            event_batch = batch(offset, end, *((f"k{i % 64}", end - 1, 1) for i in range(SIZE)))
            wire = (json.dumps(event_batch, separators=(",", ":")) + "\n").encode()
            start = time.perf_counter_ns()
            p.stdin.write(wire)
            p.stdin.flush()
            out = p.stdout.readline()
            elapsed = (time.perf_counter_ns() - start) / 1e6
            ack = json.loads(out)
            assert ack["offset"] == offset and len(ack["closed"]) == 64
            assert all(w["sum"] == factor * 16 and w["count"] == 16 for w in ack["closed"])
            if offset > WARMUP:
                latencies.append(elapsed)
        p.stdin.close()
        assert p.wait(timeout=10) == 0
    finally:
        stop(p)
    rate = SIZE * SAMPLES * 1000 / sum(latencies)
    tail = sorted(latencies)[math.ceil(.95 * SAMPLES) - 1]
    print(f"{label:28s} {rate:9,.0f} events/s    p50 {statistics.median(latencies):6.2f} ms    p95 {tail:6.2f} ms")


if __name__ == "__main__":
    print(f"{SAMPLES} batches x {SIZE} events, 64 keys, 4 shards, {WARMUP} warmups, ms per committed batch")
    with tempfile.TemporaryDirectory() as root, contextlib.ExitStack() as stack:
        job, _ = cluster(root, stack)
        num = port()
        stack.enter_context(journal("python", num, Path(root) / "sink.log"))
        job.spec.update(job="reliable", sink=dict(name="journal", runtime="Python", replicas=[f"{HOST}:{num}"]))
        job.save()
        measure(job, "Python + journal (ALO)", 10)
        del job.spec["sink"]
        job.spec["job"] = "python"
        job.save()
        measure(job, "Python + 2 workers", 10)
        job.spec.update(stages=[], job="blood_only")
        job.save()
        measure(job, "2 Blood workers", 1)
        job.spec.update(workers=["local"], job="embedded")
        job.save()
        measure(job, "Blood in-process", 1)
