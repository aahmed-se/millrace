"""A healthy request should finish while two other readers wait for input."""
from contextlib import ExitStack
from pathlib import Path
import socket
from tempfile import TemporaryDirectory
from time import monotonic

from delivery import journal, records
from integration import HOST, batch, cluster, port


def check(language):
    with TemporaryDirectory(prefix="millrace-readers-") as tmp, ExitStack() as stack:
        job, _ = cluster(tmp, stack, language)
        job.spec["workers"] = job.spec["workers"][:1]  # no reducer fallback
        sink = port()
        path = Path(tmp) / "journal"
        stack.enter_context(journal(language, sink, path))
        job.spec["sink"] = dict(name="journal", runtime=language.title(), replicas=[f"{HOST}:{sink}"])
        job.save()
        endpoints = job.spec["workers"] + [s["replicas"][0] for s in job.spec["stages"]] + [f"{HOST}:{sink}"]
        for endpoint in endpoints:
            address = (HOST, int(endpoint.rsplit(":", 1)[1]))
            stack.enter_context(socket.create_connection(address, timeout=1))
            partial = stack.enter_context(socket.create_connection(address, timeout=1))
            partial.sendall(b"\x00\x00")
        started = monotonic()
        receipt, = job.run(batch(1, 1000, (" EAST ", 10, 9)))
        elapsed = monotonic() - started
        assert elapsed < 2.5, elapsed  # below even one connection's 3s timeout
        assert receipt["closed"] == [dict(key="east", start=0, end=1000, count=1, sum=90)]
        assert records(path) == [("measurements/v1/1", receipt)]
        print(f"PASS {language} operators, sink and single Blood reducer with idle peers ({elapsed:.3f}s)")


if __name__ == "__main__":
    check("python")
    check("java")
    check("blood")
