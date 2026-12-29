"""Real Oxia, independent Blood nodes and durable source replay on loopback."""
import contextlib
import json
import os
from pathlib import Path
import signal
import socket
import struct
import sys
from delivery import take_frame
import subprocess as sp
import tempfile
import time

from integration import BIN, ROOT, ENV, HOST, batch, port, service, stop, rows

sys.path.insert(0, str(ROOT / "web"))
from server import Handler, Monitor, ThreadingHTTPServer
import threading
from urllib.error import HTTPError
from urllib.request import Request, urlopen


def wait_for(test, timeout=24):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        result = test()
        if result:
            return result
        time.sleep(.18)
    raise AssertionError(f"condition timed out: {test}")


def run(tmp, stack):
    root = Path(tmp)
    n = port()
    env = dict(ENV, MILLRACE_KV_DIR=tmp + "/node-cache", MILLRACE_PREVIEW="1", OXIA_ADDR=f"{HOST}:{n}", OXIA_NAMESPACE="default", OXIA_LEADERS="",
               MILLRACE_OXIA_CLIENT=os.environ["OXIA_BLOOD"])
    stack.enter_context(service([os.environ["OXIA_BIN"], "standalone", "--public-addr", env["OXIA_ADDR"],
        "--metrics-addr", f"{HOST}:0", "--data-dir", tmp + "/db", "--wal-dir", tmp + "/wal",
        "--log-level", "error", "--shards", "4"], n))

    def cmd(*args, data="", error=None):
        r = sp.run([BIN, *args], env=env, text=True, input=data, capture_output=True, timeout=20)
        if error:
            assert r.returncode and error in r.stderr, (args, r.stderr)
        else:
            assert r.returncode == 0, (args, r.stderr)
        return r.stdout

    def state():
        return json.loads(cmd("cluster", "test"))

    def jobs():
        return state()["jobs"]

    def start(node, slots):
        addr = f"{HOST}:{port()}"
        proc = sp.Popen([BIN, "agent", "test", root, node, addr, str(slots)], env=env)
        stack.callback(stop, proc)
        wait_for(lambda: any(n["id"] == node and n["address"] == addr for n in state()["nodes"]))
        assert proc.poll() is None
        return proc

    def put(job, *batches):
        cmd("enqueue", "test", root, job, data=rows(batches))

    def receipt(job, offset):
        path = root / "test" / job / "output" / f"{offset}.json"
        wait_for(path.exists)
        return json.loads(path.read_text())

    slow = port()
    stack.enter_context(service([sys.executable, "-c",
        'import time; from millrace import serve; serve("slow", lambda e: time.sleep(.12) or e, "127.0.0.1", ' + str(slow) + ')'], slow))
    for name in ("one", "two"):
        spec = json.loads((ROOT / "examples/jobs/local.json").read_text())
        spec["job"] = name
        if name == "one":
            spec["backend"] = "bloodkv"
        if name == "two":
            spec["stages"] = [dict(name="slow",runtime="Python",replicas=[f"{HOST}:{slow}"])]
        path = root / (name + ".json")
        path.write_text(json.dumps(spec))
        cmd("submit", "test", root, path)
        cmd("submit", "test", root, path)
    assert len(jobs()) == 2 and all(not j["owner"] for j in jobs())
    cmd("agent", "test", root, "blocked", f"{HOST}:{slow}", "1", error="cannot bind")
    assert not state()["nodes"]
    a = start("alpha", 1)
    assert [j["owner"] for j in jobs()] == ["alpha", ""]
    b = start("beta", 2)
    assert [j["owner"] for j in jobs()] == ["alpha", "beta"]
    cmd("agent", "test", root, "alpha", f"{HOST}:{port()}", "1", error="duplicate live node")
    first = batch(1, 500, ("sku", 10, 17))
    put("one", first)
    put("one", first)
    cmd("enqueue","test",root,"one",data=rows([batch(1,500,("sku",10,42))]),error="different input")
    assert receipt("one", 1)["open_count"] == 1
    print("PASS queue, slots, boot identity, spread, replay and input conflict", flush=True)
    assert list((root / "test/one").glob("page-*"))
    assert list((root / "node-cache").glob("*-alpha"))
    a.kill()
    a.wait()
    put("one", batch(2, 1000, ("sku", 950, 25)))
    assert receipt("one", 2)["closed"] == [dict(key="sku",start=0,end=1000,count=2,sum=42)]
    assert jobs()[0]["owner"] == "beta" and jobs()[0]["epoch"] == 2
    assert list((root / "node-cache").glob("*-beta"))
    monitor = Monitor(root, "test", env)
    def recovered():
        monitor.sample()
        body = json.loads(monitor.body)
        return (body["cluster"]["jobs"][0]["owner"] == "beta"
                and any(s["job"]["job"] == "one" and s["offset"] == 2 for s in body["jobs"]))
    wait_for(recovered)
    print("PASS node death, automatic reassignment and cold Blood KV recovery", flush=True)
    c = start("gamma", 2)
    wait_for(lambda: jobs()[1]["owner"] == "gamma")
    cmd("pause","test","two")
    put("two", *[batch(i, i*1000, ("a",i*1000-1,i)) for i in range(1,38)])
    assert jobs()[1]["suspended"] and jobs()[1]["offset"] == 0
    cmd("resume","test","two")
    wait_for(lambda: len(jobs()[1]["workers"]) == 2)
    assert receipt("two", 37)["closed"][0]["sum"] == 37
    assert all(receipt("two", i)["closed"][0]["sum"] == i for i in range(1,38))
    print("PASS new capacity, pause, resume, scale-out and ordered drain",flush=True)
    wait_for(lambda: jobs()[1]["scale"]["goal"] == 1, timeout=24)
    assert jobs()[1]["scale"]["changes"] >= 2
    print("PASS scale-in after cooldown",flush=True)
    for name in ["one","two"]:
        cmd("pause","test",name)
    with socket.socket() as listener:
        listener.bind((HOST,0))
        listener.listen()
        listener.settimeout(18)
        spec = json.loads((ROOT / "examples/jobs/reliable.json").read_text())
        spec["sink"]["replicas"] = [f"{HOST}:{listener.getsockname()[1]}"]
        path = root / "ack.json"
        path.write_text(json.dumps(spec))
        cmd("submit", "test", root, path)
        old = jobs()[-1]
        owner = {"beta": b, "gamma": c}[old["owner"]]
        put("accounting", batch(1,1000,("sku",10,75)))
        def ack(conn, delivery):
            data = f"ACK\t{delivery}\n".encode()
            conn.sendall(struct.pack(">I",len(data))+data)
        conn, _ = listener.accept()
        with conn:
            receipt_a = take_frame(conn)
            assert jobs()[-1]["unacked"]
            owner.send_signal(signal.SIGSTOP)
            try:
                ack(conn,receipt_a[0])
                other, _ = listener.accept()
                with other:
                    receipt_b = take_frame(other)
                    assert receipt_a == receipt_b
                    active = jobs()[-1]
                    assert active["owner"] != old["owner"] and active["epoch"] > old["epoch"]
                    ack(other,receipt_b[0])
            finally:
                owner.send_signal(signal.SIGCONT)
        assert receipt("accounting",1) == receipt_a[1]
        assert jobs()[-1]["unacked"] is False
        print("PASS expired coordinator fenced, identical receipt redelivered after takeover",flush=True)
        # Refuse all three delivery attempts on a live node. A new assignment
        # must recover the same durable outbox, without losing the next offset.
        put("accounting", batch(2,2000,("sku",1010,80)))
        for _ in range(3):
            failed, _ = listener.accept()
            with failed:
                pending = take_frame(failed)
                assert pending[0].endswith("/2")
        good, _ = listener.accept()
        with good:
            assert take_frame(good) == pending
            retried = jobs()[-1]
            assert retried["failures"] == 1 and retried["epoch"] > active["epoch"]
            assert retried["owner"] != active["owner"]
            ack(good, pending[0])
        assert receipt("accounting",2) == pending[1]
        print("PASS failed execution moved off a healthy node with pending delivery preserved",flush=True)


    # Real independent transform hosts. Delay the first slice so that the
    # coordinator must merge in source order, regardless of completion order.
    replicas = []
    for i in range(3):
        address = port()
        delay = .08 if not i else 0
        stack.enter_context(service([sys.executable, "-c",
            f'import time; from millrace import serve; serve("fan", lambda e: time.sleep({delay}) or '
            f'(e if e.value % 2 == 0 else None), "127.0.0.1", {address})'], address))
        replicas.append(f"{HOST}:{address}")
    spec = json.loads((ROOT / "examples/jobs/local.json").read_text())
    spec.update(job="parallel", stages=[dict(name="fan", runtime="Python", replicas=replicas)])
    path = root / "parallel.json"
    path.write_text(json.dumps(spec))
    cmd("submit", "test", root, path)
    before = jobs()[-1]
    cmd("scale", "test", "parallel", "fan", "4", error="not enough registered")
    cmd("scale", "test", "parallel", "fan", "0", error="positive instance count")
    cmd("scale", "test", "parallel", "@input", "2", error="non-scalable")
    cmd("scale", "test", "parallel", "@window", "2")
    cmd("scale", "test", "parallel", "fan", "3")
    current = jobs()[-1]
    assert current["owner"] == before["owner"] and current["epoch"] == before["epoch"]
    assert [op["active"] for op in current["operators"]] == [3, 2]
    assert all(op["pinned"] for op in current["operators"])
    put("parallel", batch(1, 0, *[(f"private{i}", 10, i) for i in range(9)]))
    assert receipt("parallel", 1)["open_count"] == 5
    public = Monitor(root, "test", env, preview=True, controls=True)

    def snapshot(offset):
        public.sample()
        return next((s for s in json.loads(public.body)["jobs"]
                     if s["job"]["job"] == "parallel" and s["offset"] == offset and s["trace"]), None)

    sample = wait_for(lambda: snapshot(1))
    stat = sample["trace"][0]
    assert [i["address"] for i in stat["instances"]] == replicas
    assert [i["input"] for i in stat["instances"]] == [3, 3, 3]
    assert [e["value"] for e in sample["inputs"]] == [0, 1, 2]
    assert [e["value"] for e in stat["rows"]] == [0, 2, 4]
    monitor.sample()
    assert b"private" not in monitor.body
    web = stack.enter_context(ThreadingHTTPServer(("127.0.0.1", 0), Handler))
    web.monitor = public
    threading.Thread(target=web.serve_forever, daemon=True).start()
    stack.callback(web.shutdown)
    base = f"http://127.0.0.1:{web.server_port}"

    def change(count, origin=base):
        data = json.dumps(dict(job="parallel", operator="fan", instances=count)).encode()
        headers = {"Origin":origin, "X-Millrace":"scale", "Content-Type":"application/json"}
        try:
            with urlopen(Request(base + "/api/scale", data, headers), timeout=16) as result:
                return result.status
        except HTTPError as error:
            return error.code

    assert change("1", "https://example.invalid") == 403
    assert change("4") == 409
    assert change("1") == 204
    put("parallel", batch(2, 1000, ("private0", 20, 20), ("private1", 20, 21)))
    assert sum(w["sum"] for w in receipt("parallel", 2)["closed"]) == 40
    sample = wait_for(lambda: snapshot(2))
    assert len(sample["trace"][0]["instances"]) == 1 and len(sample["windows"]) == 3
    assert change("auto") == 204
    assert not jobs()[-1]["operators"][0]["pinned"]
    cmd("scale", "test", "parallel", "@window", "auto")
    put("parallel", batch(3, 1000, ("private0", 1010, 30)))
    assert not receipt("parallel", 3)["closed"]
    sample = wait_for(lambda: snapshot(3))
    assert sample["window_offset"] == 2 and sample["windows"] and sample["last_closed"] == 0
    print("PASS operator scaling, ordered merge, protected controls and bounded live previews", flush=True)

    cmd("pause", "test", "parallel")
    spec.update(job="direct", mode="stateless", window_ms=0, shards=0, workers=[])
    path.write_text(json.dumps(spec))
    cmd("submit", "test", root, path)
    cmd("scale", "test", "direct", "@window", "1", error="non-scalable")
    cmd("scale", "test", "direct", "fan", "3")
    put("direct", batch(1, 1000, *[("k", 10, i) for i in range(9)]))
    result = receipt("direct", 1)
    assert [e["value"] for e in result["events"]] == [0, 2, 4, 6, 8]
    direct = jobs()[-1]
    assert direct["online"] and direct["mode"] == "stateless" and not direct["workers"]
    assert [op["name"] for op in direct["operators"]] == ["fan"]
    print("PASS stateless cluster scheduling, ordered fan-out and no window operator", flush=True)


if __name__ == "__main__":
    with tempfile.TemporaryDirectory(prefix="millrace-cluster-") as tmp, contextlib.ExitStack() as stack:
        run(tmp, stack)
