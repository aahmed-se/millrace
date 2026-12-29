"""Small, dependency-free MR1 operator host. Use a pure function for safe retries."""
from __future__ import annotations

from abc import ABC, abstractmethod
import json
import socket
import struct
import sys
import threading
import re
from dataclasses import dataclass
from typing import Callable

MAX_FRAME = 8 * 1024 * 1024


@dataclass(frozen=True, slots=True)
class Event:
    key: str
    ts: int
    value: int


def _read(conn: socket.socket, size: int) -> bytes:
    buf = bytearray(size)
    view = memoryview(buf)
    while view:
        n = conn.recv_into(view)
        if n == 0:
            raise EOFError("short request")
        view = view[n:]
    return bytes(buf)


def _apply(data: bytes, name: str, fn: Callable[[Event], Event | None]) -> bytes:
    lines = data.decode("utf-8").split("\n")
    if lines[0] != "MR1\t" + name or lines[-1] != "" or len(lines) > 8194:
        raise ValueError("invalid request or stage name")
    buf = bytearray(f"OK\t{name}\n", "utf-8")
    for line in lines[1:-1]:
        ts, value, key = line.split("\t")
        out = fn(Event(key, int(ts), int(value)))
        if out is None:
            continue
        if not isinstance(out, Event) or type(out.value) is not int or type(out.ts) is not int:
            raise ValueError("return an Event with integer fields, or None")
        if not 0 <= out.ts <= 253402300799999 or not -(2**63) <= out.value < 2**63:
            raise ValueError("timestamp or value out of range")
        if not out.key or len(out.key.encode()) > 128 or any(ord(c) < 32 or ord(c) == 127 for c in out.key):
            raise ValueError("invalid key")
        buf.extend(f"{out.ts}\t{out.value}\t{out.key}\n".encode())
        if len(buf) > MAX_FRAME:
            raise ValueError("reply too large")
    return bytes(buf)


def serve(name: str, fn: Callable[[Event], Event | None], host: str, port: int) -> None:
    """Bind one replica to a trusted address. Each call handles a bounded batch."""
    _listen(name, lambda data: _apply(data, name, fn), host, port)


def serve_sink(name: str, write: Callable[[str, dict], None], host: str, port: int) -> None:
    """Return only after writing durably. Raise to withhold the ACK. IDs can repeat."""
    _listen(name, _sink_handler(name, write), host, port)


def _sink_handler(name, write):
    def receive(data: bytes) -> bytes:
        header, payload = data.decode("utf-8").split("\n", 1)
        protocol, target, delivery_id = header.split("\t")
        if protocol != "S1" or target != name or not delivery_id:
            raise ValueError("unexpected sink message")
        write(delivery_id, json.loads(payload))
        return f"ACK\t{delivery_id}\n".encode()

    return receive


def _listen(name: str, handle: Callable[[bytes], bytes], host: str, port: int) -> None:
    _serve(name, handle, socket.create_server((host, port)))


def _serve(name, handle, server):
    # Bound outstanding frames. Keep each operator or sink callback serial,
    # including when different coordinators retry at the same time.
    callback = threading.Lock()

    def listen():
        while True:
            try:
                conn, _ = server.accept()
            except OSError:
                if server.fileno() < 0:
                    return
                raise
            with conn:
                conn.settimeout(3)
                try:
                    size, = struct.unpack(">I", _read(conn, 4))
                    if not 0 < size <= MAX_FRAME:
                        raise ValueError("invalid length")
                    frame = _read(conn, size)
                    with callback:
                        reply = handle(frame)
                    conn.sendall(struct.pack(">I", len(reply)) + reply)
                except (OSError, EOFError) as exc:
                    print(f"{name}: connection closed ({exc})", file=sys.stderr)
                except Exception as exc:
                    print(f"{name}: operator failed ({exc!r})", file=sys.stderr)

    with server:
        print(f"{name} listening on {server.getsockname()}", file=sys.stderr, flush=True)
        for i in range(3):
            threading.Thread(target=listen, name=f"{name}-reader-{i}", daemon=True).start()
        listen()


def _id(name: str) -> str:
    if not isinstance(name, str) or not re.fullmatch(r"[A-Za-z0-9_-]{1,64}", name):
        raise ValueError("invalid name")
    return name


class Operator(ABC):
    """One deterministic event transform. May see the same event again on retry."""
    kind = "transform"

    def __init__(self, name: str):
        self._name = _id(name)

    @property
    def name(self) -> str:
        return self._name

    @abstractmethod
    def apply(self, event: Event) -> Event | None: ...

    def serve(self, host: str, port: int) -> None:
        serve(self.name, self.apply, host, port)


class MapOperator(Operator):
    kind = "map"

    @abstractmethod
    def map(self, event: Event) -> Event | None: ...

    def apply(self, event: Event) -> Event | None:
        return self.map(event)


class FilterOperator(Operator):
    kind = "filter"

    @abstractmethod
    def keep(self, event: Event) -> bool: ...

    def apply(self, event: Event) -> Event | None:
        return event if self.keep(event) else None


class KeyByOperator(Operator):
    kind = "keyBy"

    @abstractmethod
    def key(self, event: Event) -> str: ...

    def apply(self, event: Event) -> Event:
        return Event(self.key(event), event.ts, event.value)


class SinkOperator(ABC):
    """Terminal receipt handler. A successful return acknowledges a durable write."""
    def __init__(self, name: str):
        self.name = _id(name)

    @abstractmethod
    def write(self, delivery_id: str, receipt: dict) -> None: ...

    def serve(self, host: str, port: int) -> None:
        serve_sink(self.name, self.write, host, port)


class _Function(Operator):
    def __init__(self, name, kind, fn):
        super().__init__(name)
        self.kind, self.fn = kind, fn

    def apply(self, event):
        return self.fn(event)


class Pipeline:
    """Compile a local operator pool into a job descriptor for the Blood coordinator."""
    mode = "stateful"

    def __init__(self, name: str, revision: str = "v1"):
        self.name, self.revision = _id(name), _id(revision)
        self.current = "@input"
        self.labels: dict[str, dict[str, str]] = {}
        self.steps: dict[str, Operator] = {}
        self.width, self.shards = (1000, 4) if self.mode == "stateful" else (0, 0)
        self.backend = "memory"
        self.archive_interval = 0
        self.target: SinkOperator | None = None

    def then(self, *operators: Operator) -> Pipeline:
        """Append a group in order. Reject invalid groups before changing the plan."""
        if self.target is not None:
            raise ValueError("sink must be terminal")
        pending = {}
        for op in operators:
            if not isinstance(op, Operator):
                raise TypeError("expected an event operator")
            if op.name in self.steps or op.name in pending:
                raise ValueError(f"duplicate stage {op.name}")
            pending[op.name] = op
        self.steps.update(pending)
        if pending:
            self.current = next(reversed(pending))
        return self

    def map(self, name: str, fn: Callable[[Event], Event | None]):
        return self.then(_Function(name, "map", fn))

    def filter(self, name, predicate):
        return self.then(_Function(name, "filter", lambda e: e if predicate(e) else None))

    def key_by(self, name, key):
        return self.then(_Function(name, "keyBy", lambda e: Event(key(e), e.ts, e.value)))

    def state_backend(self, backend: str) -> Pipeline:
        if self.mode != "stateful" or backend not in ("memory", "bloodkv"):
            raise ValueError("choose memory or bloodkv on a stateful pipeline")
        self.backend = backend
        return self

    def checkpoint_every(self, batches: int) -> Pipeline:
        """Export a backup after every N committed batches. Zero disables exports."""
        if type(batches) is not int or not 0 <= batches < 2**63:
            raise ValueError("expected a nonnegative batch interval")
        self.archive_interval = batches
        return self

    def window(self, milliseconds: int, shards: int):
        if self.mode == "stateless":
            raise ValueError("stateless pipelines have no window")
        if self.target is not None:
            raise ValueError("sink must be terminal")
        self.current = "@window"
        self.width, self.shards = milliseconds, shards
        return self

    def to(self, sink: SinkOperator) -> Pipeline:
        if not isinstance(sink, SinkOperator):
            raise TypeError("expected a sink operator")
        if self.target is not None or sink.name in self.steps:
            raise ValueError("duplicate sink or operator name")
        self.current = "@sink"
        self.target = sink
        return self

    def _label(self, field: str, value: str) -> Pipeline:
        if (not isinstance(value, str) or not value.strip() or len(value.encode()) > 64
                or any(ord(c) < 32 or ord(c) == 127 for c in value)):
            raise ValueError("labels require 1–64 UTF-8 bytes without control characters")
        if field == "stream":
            if self.current == "@sink":
                raise ValueError("sink has no output stream")
            if any(k != self.current and v.get("stream") == value for k, v in self.labels.items()):
                raise ValueError("duplicate output stream")
        self.labels.setdefault(self.current, {"operator": self.current})[field] = value
        return self

    def named(self, name: str) -> Pipeline:
        """Set a display name without changing the routing or checkpoint ID."""
        return self._label("name", name)

    def output(self, stream: str) -> Pipeline:
        """Name the single stream leaving the most recently added operator."""
        return self._label("stream", stream)

    @staticmethod
    def _bind(name, kind, handle):
        server = socket.create_server(("127.0.0.1", 0))
        addr = f"127.0.0.1:{server.getsockname()[1]}"
        threading.Thread(target=_serve, args=(name, handle, server), daemon=True).start()
        return dict(name=name, replicas=[addr], runtime="Python", kind=kind)

    def host(self, workers: list[str] | None = None, sink: dict | None = None):
        """Bind the composed operators on loopback and print a runnable job."""
        if workers is None:
            workers = [] if self.mode == "stateless" else ["local"]
        if self.mode == "stateless" and workers:
            raise ValueError("stateless pipelines have no reducers")
        if self.target is not None:
            if sink is not None:
                raise ValueError("choose either an attached or a remote sink")
            sink = self._bind(self.target.name, "sink", _sink_handler(self.target.name, self.target.write))
        stages = []
        for name, operator in self.steps.items():
            def handle(data, stage=name, op=operator.apply):
                return _apply(data, stage, op)
            stages.append(self._bind(name, operator.kind, handle))
        print(json.dumps(dict(job=self.name, revision=self.revision, window_ms=self.width,
                              mode=self.mode, backend=self.backend, checkpoint_every=self.archive_interval,
                              shards=self.shards, metadata="local", stages=stages,
                              workers=workers, sink=sink, labels=list(self.labels.values()))), flush=True)
        threading.Event().wait()


class StatelessPipeline(Pipeline):
    """Pass transformed events directly to the sink, with no window stage."""
    mode = "stateless"


class StatefulPipeline(Pipeline):
    """Partition by key and run durable, event-time windows."""
    mode = "stateful"
