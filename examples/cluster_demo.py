"""Start real local agents and submit example data. All placement and scaling live in Blood."""
import contextlib
import json
import os
import random
import socket
import subprocess as sp
import sys
import threading
import time

from launchers import PIPELINES
from live import BIN, ENV, descriptor, process


def address():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return "127.0.0.1:" + str(sock.getsockname()[1])


def generate(root, env, name, index, stop):
    rng = random.Random(902 + index)
    base = root / "demo" / name
    seq = 0
    tick = 0
    while not stop.is_set():
        # An occasional burst gives the scheduler work to redistribute.
        burst = 44 if tick % 55 == (4, 23, 41)[index] else 1
        packets = []
        now = int(time.time() * 1000)
        for k in range(burst):
            seq += 1
            watermark = now - burst + k
            rows = []
            for i in range(rng.randrange(85, 180) if index else rng.randrange(160, 340)):
                if index == 2:
                    key = f"zone-{i%6}/meter-{i%59}"
                    value = rng.randrange(-20, 400)
                elif index == 1:
                    key = f"rack-{i%9}/probe-{i%27}"
                    value = rng.randrange(1100, 2400)
                else:
                    key = f"{rng.choice(['East','West','North','South'])}/s{i%28}/{rng.choice([0,5,10,15,110])}"
                    value = rng.randrange(200, 80000)
                rows.append(dict(key=key, ts=watermark-rng.randrange(450), value=value))
            packets.append(json.dumps(dict(offset=seq, watermark=watermark, events=rows)))
        try:
            sp.run([BIN, "enqueue", "demo", root, name], input="\n".join(packets)+"\n",
                   text=True, env=env, check=True, timeout=15, stdout=sp.DEVNULL)
        except (OSError, sp.SubprocessError) as error:
            if not stop.is_set():
                print(f"demo producer {name}: {error}", file=sys.stderr)
            return
        # Only the isolated demo prunes its own generated files. An output
        # proves its checkpoint was published before the cutoff.
        if tick % 75 == 0 and seq > 128:
            anchor = base / "output" / f"{seq-128}.json"
            if anchor.exists():
                cutoff = anchor.stat().st_mtime_ns
                for directory, pattern in [(base,"snap-*"),(base/"input","*.json"),(base/"output","*.json")]:
                    for f in directory.glob(pattern):
                        if f.stat().st_mtime_ns < cutoff:
                            f.unlink(missing_ok=True)
        tick += 1
        stop.wait(.8)


@contextlib.contextmanager
def demo(root):
    with contextlib.ExitStack() as stack:
        addr = address()
        env = dict(ENV, MILLRACE_PREVIEW="1", OXIA_ADDR=addr, OXIA_NAMESPACE="default", OXIA_LEADERS="",
                   MILLRACE_OXIA_CLIENT=os.environ["OXIA_BLOOD"])
        db = stack.enter_context(process([os.environ["OXIA_BIN"], "standalone",
            "--public-addr", addr, "--metrics-addr", "127.0.0.1:0", "--data-dir", root / "db",
            "--wal-dir", root / "wal", "--log-level", "error", "--shards", "4"]))
        def cluster():
            return json.loads(sp.check_output([BIN, "cluster", "demo"], env=env,
                                              stderr=sp.DEVNULL, timeout=8))
        for _ in range(60):
            if db.poll() is not None:
                raise RuntimeError("Oxia stopped during startup")
            try:
                cluster()
                break
            except sp.CalledProcessError:
                time.sleep(.15)
        else:
            raise TimeoutError("Oxia unavailable")
        for i in range(1,4):
            node = f"node-{i:02}"
            child = stack.enter_context(process([BIN,"agent","demo",root,node,address(),"2"],env=env))
            for _ in range(60):
                if child.poll() is not None:
                    raise RuntimeError(f"{node} stopped")
                if any(n["id"] == node for n in cluster()["nodes"]):
                    break
                time.sleep(.1)
            else:
                raise TimeoutError(f"{node} did not register")
        jobs = []
        for lang in PIPELINES:
            path = descriptor(stack, root, ["local"], lang, replicas=3)
            sp.run([BIN,"submit","demo",root,path],env=env,check=True,timeout=15)
            jobs.append(path.stem)
        stop = threading.Event()
        threads = [threading.Thread(target=generate, args=(root,env,name,i,stop), daemon=True)
                   for i,name in enumerate(jobs)]
        for t in threads:
            t.start()
        try:
            yield env
        finally:
            stop.set()
            for t in threads:
                t.join(3)
