"""Run only against a standalone, temporary Oxia. No existing database is contacted."""
import json
import os
from pathlib import Path
import select
import subprocess as sp
import tempfile

from delivery import verify
from integration import ROOT, ENV, HOST, Job, batch, port, rows, service, stop


def reply(p, batch):
    p.stdin.write(rows([batch]))
    p.stdin.flush()
    assert select.select([p.stdout], [], [], 15)[0], "coordinator timed out"
    line = p.stdout.readline()
    if not line:
        raise RuntimeError(p.stderr.read(1024))
    return json.loads(line)


def main():
    server = os.environ.get("OXIA_BIN", "oxia")
    client = os.environ.get("OXIA_BLOOD", "oxia-blood")
    n = port()
    addr = f"{HOST}:{n}"
    env = dict(ENV, OXIA_ADDR=addr, OXIA_NAMESPACE="default", OXIA_LEADERS="",
               MILLRACE_OXIA_CLIENT=client)
    with tempfile.TemporaryDirectory(prefix="millrace-oxia-") as tmp:
        cmd = [server, "standalone", "--public-addr", addr, "--metrics-addr", f"{HOST}:0",
               "--data-dir", tmp + "/db", "--wal-dir", tmp + "/wal", "--log-level", "error",
               "--shards", "4"]
        with service(cmd, n):
            verify("python", env, "oxia")
            verify("java", env, "oxia")
            verify("blood", env, "oxia")
            spec = json.loads((ROOT / "examples/jobs/local.json").read_text())
            spec["metadata"] = "oxia"
            job = Job(tmp, spec, env)
            a = batch(1, 500, ("x", 1, 3))
            b = batch(2, 1000, ("x", 10, 5))
            c = batch(2, 1000, ("x", 10, 13))
            receipt, = job.run(a)
            assert job.inspect()["batch"] == a
            # Both processes have the exact same expected version after their replay handshake.
            writers = []
            try:
                for _ in range(2):
                    p = sp.Popen(job.cmd(), stdin=sp.PIPE, stdout=sp.PIPE, stderr=sp.PIPE,
                                 text=True, cwd=ROOT, env=env)
                    writers.append(p)
                    assert reply(p, a) == receipt
                success = reply(writers[0], b)
                assert success["closed"][0]["sum"] == 8
                losing, err = writers[1].communicate(rows([c]), timeout=15)
                assert writers[1].returncode == 1 and "version conflict" in err and not losing, err
            finally:
                for p in writers:
                    stop(p)
            assert job.inspect()["batch"] == b
            assert job.run(b) == [success]
            head = sp.check_output([server, "client", "-a", addr, "get",
                                    "/millrace/v1/quickstart/head"], timeout=10, text=True).strip()
            assert head.startswith("snap-") and len(head) <= 64, head
            path = Path(tmp) / "state/quickstart" / head
            assert json.loads(path.read_text())["batch"] == b
            path.rename(path.with_suffix(".missing"))
            job.run(b, error="cannot read checkpoint")
            print("PASS four-shard Oxia, stale coordinator rejected, head verified, missing state fails closed")


if __name__ == "__main__":
    main()
