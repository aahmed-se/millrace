"""State semantics and restore tests using the real Blood client on loopback."""
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import subprocess as sp
from tempfile import TemporaryDirectory
from threading import Thread

from integration import ROOT, ENV, HOST, Job, batch, launcher, port, stop
from delivery import journal, records, verify


def stateless(language):
    with TemporaryDirectory() as tmp:
        log = Path(tmp) / "sink.log"
        cmd = [*launcher(language, "clean"), f"--journal={log}"]
        host = sp.Popen(cmd, text=True, env=ENV, stdout=sp.PIPE, cwd=ROOT)
        try:
            spec = json.loads(host.stdout.readline())
            assert spec["mode"] == "stateless" and not spec.get("workers")
            job = Job(tmp, spec)
            first = batch(1, 900, (" First ", 300, 4), ("discard", 200, -1), ("NEXT", 40, 2))
            result, = job.run(first)
            assert result["events"] == batch(1, 900, ("first", 300, 40), ("next", 40, 20))["events"]
            assert result["filtered"] == 1 and not result["closed"] and not result["open_count"]
            assert job.run(first) == [result]
            assert records(log) == [("clean-readings/v1/1", result)]
            prior, = job.run(batch(2, 900, ("OLD", 1, 7)))
            assert not prior["late"] and prior["events"][0]["value"] == 70
            assert not job.inspect()["open"]
            for patch in [dict(backend="bloodkv"), dict(window_ms=1), dict(workers=["local"])]:
                Job(tmp, dict(spec, **patch)).run(error="stateless pipelines")
        finally:
            stop(host)
    print(f"PASS {language} stateless order, named output, sink replay and validation", flush=True)


def local(backend):
    return dict(job="state", revision="v1", metadata="local", workers=["local"],
                stages=[], window_ms=1000, shards=8, backend=backend)


def parity():
    with TemporaryDirectory() as a, TemporaryDirectory() as b:
        mem, kv = Job(a, local("memory")), Job(b, local("bloodkv"))
        data = [batch(1, 0, ("a", 400, 10), ("b", 800, 20), ("a", 1200, 2)),
                batch(2, 500, ("b", 900, 5)), batch(3, 1000),
                batch(4, 1000, ("c", 999, 1), ("a", 1300, -1)), batch(5, 2000)]
        for item in data:
            assert kv.run(item) == mem.run(item)
            cp = kv.inspect()
            assert cp["open"] == mem.inspect()["open"]
            assert len(cp["refs"]) == 8
        assert not cp["open"] and not any(r["id"] for r in cp["refs"])
        assert cp["totals"]["late"] == 1
        Job(a, local("bloodkv")).run(error="state backend changed")
        Job(b, local("memory")).run(error="state backend changed")
        Job(a, dict(job="state", revision="v1", metadata="local", mode="stateless", stages=[])).run(
            error="job semantics changed")
    print("PASS memory and KV parity on restart, sparse updates, empty watermark, late data and deletes", flush=True)


class Object(BaseHTTPRequestHandler):
    def reply(self, status, data=b""):
        self.send_response(status)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        if self.path not in self.server.objects:
            return self.reply(404)
        self.reply(200, self.server.objects[self.path])

    def do_PUT(self):
        data = self.rfile.read(int(self.headers["Content-Length"]))
        if self.server.reject:
            return self.reply(503)
        if self.headers.get("If-None-Match") != "*":
            return self.reply(400)
        if self.path in self.server.objects:
            return self.reply(412)
        self.server.objects[self.path] = data
        self.reply(201)

    def log_message(self, *args):
        pass


def transfer(job, ident=None, error=None):
    args = job.cmd("backup") if ident is None else [*job.cmd("restore"), ident]
    r = sp.run(args, env=job.env, text=True, capture_output=True, timeout=20)
    if error:
        assert r.returncode and error in r.stderr, (r.returncode, r.stderr)
    else:
        assert not r.returncode and len(r.stdout.strip()) == 64, r.stderr
    return r.stdout.strip()


def remote(server, env):
    with TemporaryDirectory() as a, TemporaryDirectory() as b:
        spec = dict(local("bloodkv"), checkpoint_every=1)
        src, dst = Job(a, spec, env), Job(b, spec, env)
        src.run(batch(1, 0, ("a", 400, 10), ("b", 800, 20)), extra="backup state/1")
        assert len(server.objects) == 3
        src.run(batch(2, 400, ("a", 100, 8)), extra="backup state/2")
        assert len(server.objects) == 5
        ident = transfer(src)
        assert list(server.objects)[-1] == "/" + ident and len(server.objects) == 5
        cp = src.inspect()
        assert not json.loads(server.objects["/" + ident])["open"]
        page = "/" + next(r["id"] for r in cp["refs"] if r["id"])
        saved = server.objects.pop(page)
        transfer(dst, ident, "object get failed")
        server.objects[page] = b"wrong"
        transfer(dst, ident, "object get failed")
        transfer(src, error="object put failed")
        assert dst.inspect()["batch"]["offset"] == 0
        server.objects[page] = saved
        transfer(dst, "0" * 64, "object get failed")
        transfer(Job(b, dict(spec, revision="v2"), env), ident, "job semantics changed")
        dst.save()
        assert transfer(dst, ident) == ident
        assert dst.inspect() == cp
        transfer(dst, ident, "restore requires empty state")
        server.reject = True
        try:
            result, = dst.run(batch(3, 1000), extra="backup failed at offset 3")
            assert sorted(w["sum"] for w in result["closed"]) == [18, 20]
            assert dst.inspect()["batch"]["offset"] == 3 and len(server.objects) == 5
        finally:
            server.reject = False
        transfer(dst)
        assert len(server.objects) == 6
    print("PASS incremental object uploads, corruption, incompatible plan, safe restore and backup outage", flush=True)


def outbox(env):
    with TemporaryDirectory() as a, TemporaryDirectory() as b:
        n = port()
        spec = dict(job="forward", revision="v1", mode="stateless", metadata="local", stages=[],
                    sink=dict(name="journal", runtime="Python", replicas=[f"{HOST}:{n}"]))
        src, dst = Job(a, spec, env), Job(b, spec, env)
        src.run(batch(1, 100, ("event", 21, 7)), error="remains unacknowledged")
        cp = src.inspect()
        assert cp["unacked"]
        transfer(dst, transfer(src))
        log = Path(b) / "journal"
        with journal("python", n, log):
            dst.run()
            assert records(log) == [("forward/v1/1", cp["receipt"])]
            assert not dst.inspect()["unacked"]
    print("PASS stateless backup restores the unacknowledged receipt and original delivery ID", flush=True)


if __name__ == "__main__":
    for lang in ("blood", "python", "java"):
        stateless(lang)
    parity()
    verify("blood", backend="bloodkv")
    with ThreadingHTTPServer((HOST, 0), Object) as server:
        server.objects, server.reject = {}, False
        Thread(target=server.serve_forever, daemon=True).start()
        env = dict(ENV, MILLRACE_OBJECT_CLIENT=str(ROOT / ".build/millrace-objects"),
                   MILLRACE_OBJECT_TEST_PORT=str(server.server_port))
        try:
            remote(server, env)
            outbox(env)
        finally:
            server.shutdown()
