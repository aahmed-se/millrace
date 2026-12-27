"""End-to-end durability tests using actual Blood, Python and Java processes."""
import contextlib
import json
from pathlib import Path
import socket
import struct
import threading
import subprocess as sp
import sys
import tempfile

from integration import ROOT, HOST, ENV, batch, cluster, port, rows, service, stop


def journal(language, num, file):
    cmd = ([sys.executable, "examples/python/journal.py"] if language == "python"
           else ["java", "-cp", ".build/java", "Journal"])
    return service([*cmd, HOST, str(num), str(file)], num)


def records(path):
    entries = []
    for line in path.read_text().splitlines():
        key, body = line.split("\t", 1)
        entries.append((key, json.loads(body)))
    return entries


def take_frame(conn):
    conn.settimeout(10)
    with conn.makefile("rb") as stream:
        size, = struct.unpack(">I", stream.read(4))
        header, payload = stream.read(size).decode().split("\n", 1)
        version, name, key = header.split("\t")
        assert (version, name) == ("S1", "journal")
        return key, json.loads(payload)


def verify(language, env=ENV, metadata="local"):
    with tempfile.TemporaryDirectory() as root, contextlib.ExitStack() as stack:
        job, (_, _, normalizer, scaler) = cluster(root, stack, language)
        job.env = env
        file = Path(root) / "sink.log"
        sink_port = port()
        job.spec.update(metadata=metadata, job=f"delivery_{language}",
                        sink=dict(name="journal", runtime=language.title(), replicas=[f"{HOST}:{sink_port}"]))
        job.save()
        first = batch(1, 1000, ("A", 25, 4), ("a", 99, 3))
        second = batch(2, 2000, ("B", 1001, 1))
        # No transform host at the configured endpoint. A restart with empty stdin must retry it.
        healthy = job.spec["stages"][0]["replicas"]
        job.spec["stages"][0]["replicas"] = [f"{HOST}:{port()}"]
        job.save()
        job.run(first, error="stage normalize failed")
        cp = job.inspect()
        assert cp["pending"] == first and cp["batch"]["offset"] == 0
        job.spec["stages"][0]["replicas"] = healthy
        job.save()
        # The transforms now succeed but the sink is offline. Offset 2 must stay behind 1.
        job.run(second, error="remains unacknowledged")
        cp = job.inspect()
        assert cp["unacked"] and cp["batch"] == first
        assert cp["receipt"]["closed"][0]["sum"] == 70
        with journal(language, sink_port, file):
            assert job.run() == []
            assert job.inspect()["unacked"] is False
            assert job.run(first) == [cp["receipt"]]
            assert records(file) == [(f"delivery_{language}/v1/1", cp["receipt"])]

        # A consumer receives the second output but loses its ACK. Kill the coordinator
        # during this uncertainty window. The new consumer must see the same ID and body.
        with socket.socket() as listener:
            listener.settimeout(15)
            listener.bind((HOST, 0))
            listener.listen()
            job.spec["sink"]["replicas"] = [f"{HOST}:{listener.getsockname()[1]}"]
            job.save()
            proc = sp.Popen(job.cmd(), stdin=sp.PIPE, stdout=sp.PIPE, stderr=sp.PIPE,
                            text=True, env=job.env, cwd=ROOT)
            try:
                proc.stdin.write(rows([second]))
                proc.stdin.flush()
                conn, _ = listener.accept()
                with conn:
                    lost = take_frame(conn)
                    assert lost[0] == f"delivery_{language}/v1/2"
                    proc.kill()
                    proc.wait(timeout=5)
            finally:
                stop(proc)
        assert job.inspect()["unacked"] is True
        stop(normalizer)
        stop(scaler)
        num = port()
        job.spec["sink"]["replicas"] = [f"{HOST}:{num}"]
        job.save()
        with journal(language, num, file):
            job.run()
            job.run()
            assert records(file)[1:] == [lost]
            assert job.inspect()["unacked"] is False
        print(f"PASS {metadata}/{language} durable input, offline sink, lost ACK, SIGKILL, redelivery and dedup")


def wrong_ack():
    # An unrelated ID cannot clear an outbox. A good retry must carry identical output.
    with tempfile.TemporaryDirectory() as root, socket.socket() as listener:
        from integration import Job
        listener.bind((HOST, 0))
        listener.listen()
        listener.settimeout(10)
        spec = json.loads((ROOT / "examples/jobs/reliable.json").read_text())
        spec["sink"]["replicas"] = [f"{HOST}:{listener.getsockname()[1]}"]
        job = Job(root, spec)
        received = []

        def consume():
            for i in range(2):
                conn, _ = listener.accept()
                with conn:
                    delivery = take_frame(conn)
                    received.append(delivery)
                    key = "wrong" if i == 0 else delivery[0]
                    ack = f"ACK\t{key}\n".encode()
                    conn.sendall(struct.pack(">I", len(ack)) + ack)

        host = threading.Thread(target=consume, daemon=True)
        host.start()
        reply, = job.run(batch(1, 1000, ("k", 123, 2)), extra="mismatched acknowledgement")
        host.join(5)
        assert received == [("accounting/v1/1", reply)] * 2
        assert not job.inspect()["unacked"]
        print("PASS mismatched acknowledgement rejected and same delivery retried")


if __name__ == "__main__":
    wrong_ack()
    verify("python")
    verify("java")
