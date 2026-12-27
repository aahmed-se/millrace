"""Single entry point for the Python examples."""
import sys

from checkout import checkout
from journal import Journal
from normalize import Normalize
from scale import Scale


def main(args):
    match args:
        case ["checkout", sink, worker, *more]:
            pipeline = checkout()
            workers = [worker, *more]
            if sink.startswith("--journal="):
                pipeline.to(Journal(sink.removeprefix("--journal="))).named("Local journal").host(workers)
            elif sink == "-":
                pipeline.host(workers)
            else:
                pipeline.host(workers, dict(name="journal", replicas=[sink], runtime="Python", kind="sink"))
        case ["normalize", host, port]:
            Normalize("normalize").serve(host, int(port))
        case ["scale", host, port]:
            Scale("scale").serve(host, int(port))
        case ["journal", host, port, path]:
            Journal(path).serve(host, int(port))
        case _:
            raise SystemExit("usage: launcher.py checkout --journal=PATH|IP:PORT|- WORKER... "
                             "| normalize|scale HOST PORT | journal HOST PORT PATH")


if __name__ == "__main__":
    main(sys.argv[1:])
