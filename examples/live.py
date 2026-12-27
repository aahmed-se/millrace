"""Two live applications on private loopback ports. Used by the dashboard and tests."""
import contextlib
import json
import math
import os
from pathlib import Path
import random
import select
import socket
import subprocess as sp
import sys
import threading
import time

ROOT = Path(__file__).resolve().parents[1]
BIN = ROOT / ".build/millrace"
ENV = {**os.environ, "PYTHONPATH": str(ROOT / "sdk/python"),
       "PYTHONDONTWRITEBYTECODE": "1", "MILLRACE_MONITOR": "1"}
for var in ("OXIA_ADDR", "OXIA_LEADERS", "MILLRACE_OXIA_CLIENT"):
    ENV.pop(var, None)


@contextlib.contextmanager
def process(cmd, **kwargs):
    kwargs.setdefault("env", ENV)
    child = sp.Popen(cmd, cwd=ROOT, text=True, **kwargs)
    try:
        yield child
    finally:
        if child.poll() is None:
            child.terminate()
            try:
                child.wait(timeout=4)
            except sp.TimeoutExpired:
                child.kill()
                child.wait()
        for stream in [child.stdin, child.stdout]:
            if stream:
                stream.close()


def endpoint(stack, command):
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    address = f"127.0.0.1:{port}"
    child = stack.enter_context(process(command(address, str(port)), stderr=sp.DEVNULL))
    for _ in range(200):
        if child.poll() is not None:
            raise RuntimeError(f"failed to start {address}")
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=.1):
                return address
        except OSError:
            time.sleep(.025)
    raise TimeoutError(address)


def descriptor(stack, root, workers, language, attached=False, replicas=1):
    java = ["java", "-cp", ".build/java"]
    if language == "python":
        consumer = [sys.executable, "examples/python/journal.py"]
        stages = [sys.executable, "examples/python/checkout.py"]
    else:
        consumer = [*java, "Journal"]
        stages = [*java, "SensorAlerts"]
    journal = root / (language + ".log")
    sink = (f"--journal={journal}" if attached else
            endpoint(stack, lambda _, port: [*consumer, "127.0.0.1", port, journal]))
    if attached and replicas != 1:
        raise ValueError("use an independent journal when registering multiple transform hosts")
    spec = None
    for _ in range(replicas):
        host = stack.enter_context(process([*stages, sink, *workers], stdout=sp.PIPE))
        if not select.select([host.stdout], [], [], 10)[0]:
            raise TimeoutError(f"{language} operator host did not start")
        candidate = json.loads(host.stdout.readline())
        if spec is None:
            spec = candidate
        else:
            for stage, replica in zip(spec["stages"], candidate["stages"], strict=True):
                if stage["name"] != replica["name"]:
                    raise ValueError("different operator order on replica host")
                stage["replicas"].extend(replica["replicas"])
    job = root / (spec["job"] + ".json")
    job.write_text(json.dumps(spec, indent=2))
    return job


def pipeline(stack, root, workers, language, attached=False, preview=False):
    job = descriptor(stack, root, workers, language, attached)
    return stack.enter_context(process([BIN, "run", job, root], stdin=sp.PIPE, stdout=sp.PIPE,
                                       env=dict(ENV, MILLRACE_PREVIEW="1" if preview else "0")))


def submit(child, seq, now, events):
    msg = dict(offset=seq, watermark=now, events=events)
    child.stdin.write(json.dumps(msg, separators=(",", ":")) + "\n")
    child.stdin.flush()
    if not select.select([child.stdout], [], [], 20)[0]:
        raise TimeoutError("coordinator did not complete a live batch")
    data = child.stdout.readline()
    if not data:
        raise RuntimeError("coordinator stopped")
    return json.loads(data)


def feed(child, index, stop):
    rng = random.Random(608 + index)
    seq = 1
    try:
        while not stop.is_set():
            start = time.monotonic()
            t = int(time.time() * 1000)
            count = int((1200 if not index else 780) * (1 + .32 * math.sin(start / 4 + index)
                        + .16 * math.sin(start * 1.4) + rng.uniform(-.13, .13)))
            rows = []
            for i in range(count):
                if index == 0:
                    key = f"{rng.choice(['East','West','South','North','Central','Pacific'])}/s{i%28}/{rng.choice([0,5,10,15,110])}"
                    value = rng.randrange(240, 120000)
                else:
                    key = f"site-{i%16}/probe-{i%67}"
                    value = rng.randrange(1100, 2400)
                ts = t - (22000 if rng.random() < .002 else rng.randrange(450))
                rows.append(dict(key=key, value=value, ts=ts))
            submit(child, seq, t, rows)
            seq += 1
            stop.wait(max(0, .5 - (time.monotonic() - start)))
    except Exception as error:
        if not stop.is_set():
            print(f"pipeline stopped: {error}", file=sys.stderr)


@contextlib.contextmanager
def applications(root, automatic=True):
    with contextlib.ExitStack() as stack:
        workers = [endpoint(stack, lambda addr, _: [BIN, "worker", addr]) for _ in range(2)]
        children = [pipeline(stack, Path(root), workers, lang, preview=automatic) for lang in ("python", "java")]
        stop = threading.Event()
        threads = []
        try:
            if automatic:
                for i, proc in enumerate(children):
                    thread = threading.Thread(target=feed, args=(proc, i, stop), daemon=True)
                    thread.start()
                    threads.append(thread)
            yield children
        finally:
            stop.set()
            for t in threads:
                t.join(2)
