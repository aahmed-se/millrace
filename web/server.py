"""Local monitor for Millrace. The server never reads event or checkpoint files."""
import argparse
import collections
import contextlib
import json
import os
import re
from pathlib import Path
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import signal
import subprocess as sp
import sys
import tempfile
import threading
import time

from sources import catalog

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "examples"))


class Monitor:
    def __init__(self, root, group=None, env=None, preview=False, controls=False):
        self.preview = preview
        self.controls = bool(group and controls)
        self.root = root
        self.group = group
        self.env = env
        self.cluster = None
        if group:
            self.cluster = dict(group=group, time=0, ttl=5000, nodes=[], jobs=[])
        self.traces = {}
        self.recent_windows = {}
        self.lock = threading.Lock()
        self.body = b'{"jobs":[]}'
        self.stopped = threading.Event()

    def sample(self):
        with self.lock:
            self._collect_snapshot()

    def _collect_snapshot(self):
        wall = int(time.time() * 1000)
        now = time.monotonic()
        jobs = []
        seen = set()
        files = []
        assignments = {}
        if self.group:
            try:
                out = sp.check_output([HERE.parent / ".build/millrace", "cluster", self.group],
                                      env=self.env, timeout=4, stderr=sp.DEVNULL)
                self.cluster = json.loads(out)
            except (OSError, sp.SubprocessError, ValueError):
                pass  # retain the last reading with its original timestamp
            files = [self.root / self.group / a["job"] / f'monitor-{a["epoch"]}.json'
                     for a in self.cluster["jobs"] if re.fullmatch(r"[A-Za-z0-9_-]{1,64}", a["job"])]
            assignments = {a["job"]: a for a in self.cluster["jobs"]}
        else:
            files = sorted(self.root.glob("*/monitor.json"))
        for file in files:
            try:
                if file.is_symlink() or file.parent.is_symlink() or file.stat().st_size > 262144:
                    continue
                snapshot = json.loads(file.read_text())
                spec = snapshot["job"]
                name = spec["job"]
                if name != file.parent.name:
                    continue
                if self.group:
                    placement = assignments[name]
                    if placement["workers"]:
                        spec["workers"] = placement["workers"]
                    if placement["suspended"] or not placement["owner"]:
                        snapshot["status"] = "idle"
                    snapshot["pending"] = placement["pending"]
                    snapshot["unacked"] = placement["unacked"]
                key = (name, spec["revision"])
                if not self.preview or not snapshot.get("preview"):
                    self.recent_windows.pop(key, None)
                    snapshot["preview"] = False
                    snapshot["inputs"], snapshot["windows"] = [], []
                    for op in snapshot.get("trace", []):
                        op["rows"] = []
                else:
                    # Keep the latest emission visible between window boundaries.
                    offset = snapshot["offset"]
                    if snapshot.get("windows"):
                        self.recent_windows[key] = (offset, snapshot["windows"][:3])
                    if key in self.recent_windows:
                        emitted, rows = self.recent_windows[key]
                        if emitted <= offset:
                            snapshot["window_offset"], snapshot["windows"] = emitted, rows
                        else:
                            del self.recent_windows[key]
                totals = snapshot["totals"]
                before, stamp, history = self.traces.get(key, (totals, now, collections.deque(maxlen=900)))
                elapsed = max(.001, now - stamp)
                incoming = max(0, totals["input"] - before["input"])
                passing = max(0, incoming - (totals["filtered"] - before["filtered"]))
                if stamp != now:
                    history.append([wall, round(incoming / elapsed, 2), round(passing / elapsed, 2)])
                self.traces[key] = (totals, now, history)
                seen.add(key)
                if snapshot["status"] in ("starting", "running") and wall - snapshot["updated_ms"] > 5000:
                    snapshot["status"] = "idle"
                snapshot["history"] = list(history)
                jobs.append(snapshot)
            except (OSError, ValueError, KeyError, TypeError):
                continue
        for key in self.traces.keys() - seen:
            del self.traces[key]
            self.recent_windows.pop(key, None)
        self.body = json.dumps(dict(time=wall, jobs=jobs, cluster=self.cluster, controls=self.controls), separators=(",", ":")).encode()

    def collect(self):
        while not self.stopped.wait(1):
            self.sample()


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_POST(self):
        monitor = self.server.monitor
        if self.path != "/api/scale" or not monitor.controls:
            return self.send_error(404)
        host = self.headers.get("Host", "")
        if (host not in (f"127.0.0.1:{self.server.server_port}", f"localhost:{self.server.server_port}")
                or self.headers.get("Origin") != f"http://{host}" or self.headers.get("X-Millrace") != "scale"
                or self.headers.get_content_type() != "application/json"):
            return self.send_error(403)
        try:
            size = int(self.headers.get("Content-Length", "0"))
            if not 0 < size <= 1024:
                raise ValueError()
            body = json.loads(self.rfile.read(size))
            job, op, amount = (body[k] for k in ("job","operator","instances"))
            if (not re.fullmatch(r"[A-Za-z0-9_-]{1,64}",job)
                    or not re.fullmatch(r"@window|[A-Za-z0-9_-]{1,64}",op)
                    or not re.fullmatch(r"auto|[1-9][0-9]?",amount)):
                raise ValueError()
        except (ValueError, TypeError, KeyError):
            return self.send_error(400)
        try:
            sp.run([HERE.parent / ".build/millrace", "scale", monitor.group, job, op, amount],
                   env=monitor.env, timeout=12, check=True, capture_output=True)
        except (OSError, sp.SubprocessError):
            return self.send_error(409, "Scaling rejected or unavailable")
        monitor.sample()
        self.send_response(204)
        self.end_headers()

    def do_GET(self):
        if self.headers.get("Host", "").split(":")[0] not in ("127.0.0.1", "localhost"):
            return self.send_error(403)
        route = self.path.partition("?")[0]
        if route == "/api/jobs":
            data, mime = self.server.monitor.body, "application/json"
        elif route == "/api/cluster":
            data, mime = json.dumps(self.server.monitor.cluster).encode(), "application/json"
        elif route == "/api/sources":
            data, mime = self.server.sources, "application/json"
        elif route == "/dashboard.wasm":
            data, mime = (HERE.parent / ".build/dashboard.wasm").read_bytes(), "application/wasm"
        elif route in ("/", "/app.js", "/wasm.mjs", "/style.css"):
            file, mime = {"/": ("index.html", "text/html"), "/app.js": ("app.js", "text/javascript"),
                          "/wasm.mjs": ("wasm.mjs", "text/javascript"), "/style.css": ("style.css", "text/css")}[route]
            data = (HERE / file).read_bytes()
        else:
            return self.send_error(404)
        self.send_response(200)
        self.send_header("Content-Type", mime if mime == "application/wasm" else mime + "; charset=utf-8")
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("Content-Security-Policy", "default-src 'self'; script-src 'self' 'wasm-unsafe-eval'; style-src 'self' 'unsafe-inline'; frame-ancestors 'none'; base-uri 'none'")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--state", type=Path, default=Path(".state"))
    p.add_argument("--port", type=int, default=7431)
    mode = p.add_mutually_exclusive_group()
    mode.add_argument("--cluster", help="read the named Oxia cluster and shared state")
    mode.add_argument("--cluster-demo", action="store_true", help="temporary Oxia and three Blood agents")
    mode.add_argument("--demo", action="store_true", help="run all three live examples using disposable state")
    p.add_argument("--sources", type=Path, help="opt-in source catalog for local clients")
    p.add_argument("--preview", action="store_true", help="expose opt-in record samples on loopback")
    p.add_argument("--controls", action="store_true", help="enable local cluster scaling requests")
    args = p.parse_args()
    if args.cluster and not re.fullmatch(r"[A-Za-z0-9_-]{1,64}", args.cluster):
        p.error("invalid cluster name")
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(0))
    with contextlib.ExitStack() as stack:
        server = stack.enter_context(ThreadingHTTPServer(("127.0.0.1", args.port), Handler))
        manifest = args.sources or (HERE.parent / "dashboard.sources.json" if args.demo or args.cluster_demo else None)
        server.sources = catalog(manifest)
        root = args.state.resolve()
        env = os.environ.copy()
        if args.cluster_demo:
            from cluster_demo import demo
            root = Path(stack.enter_context(tempfile.TemporaryDirectory(prefix="millrace-cluster-demo-")))
            args.cluster = "demo"
            env = stack.enter_context(demo(root))
        if args.demo:
            from live import applications
            root = Path(stack.enter_context(tempfile.TemporaryDirectory(prefix="millrace-live-")))
            stack.enter_context(applications(root))
        server.monitor = Monitor(root, args.cluster, env, preview=args.preview or args.demo or args.cluster_demo,
                                 controls=args.controls or args.cluster_demo)
        server.monitor.sample()
        threading.Thread(target=server.monitor.collect, daemon=True).start()
        stack.callback(server.monitor.stopped.set)
        print(f"Millrace http://127.0.0.1:{server.server_port}/", flush=True)
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass


if __name__ == "__main__":
    main()
