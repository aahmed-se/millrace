"""Run one finite pipeline using temporary ports and state. Print receipts as NDJSON."""
import argparse
from contextlib import ExitStack
import json
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory

from live import BIN, ROOT, endpoint, pipeline, process, submit

EXAMPLES = ROOT / "examples"


def measurements(stack, root, workers):
    """Connect two standalone operators to the measurement job descriptor."""
    spec = json.loads((EXAMPLES / "jobs/cluster.json").read_text())
    spec["workers"] = workers
    for stage in spec["stages"]:
        script = EXAMPLES / "python" / (stage["name"] + ".py")
        stage["replicas"] = [endpoint(stack, lambda _, port: [sys.executable, script, "127.0.0.1", port])]
    config = root / "measurements.json"
    config.write_text(json.dumps(spec))
    return stack.enter_context(process([BIN, "run", config, root], stdin=subprocess.PIPE, stdout=subprocess.PIPE))


def run(name):
    with TemporaryDirectory(prefix="millrace-example-") as directory, ExitStack() as stack:
        root = Path(directory)
        workers = [endpoint(stack, lambda addr, _: [BIN, "worker", addr]) for _ in range(2)]
        if name == "distributed":
            child = measurements(stack, root, workers)
            data = "input"
        else:
            language = "python" if name == "checkout" else "java"
            child = pipeline(stack, root, workers, language, attached=True)
            data = name
        with (EXAMPLES / "data" / f"{data}.ndjson").open() as batches:
            for line in batches:
                batch = json.loads(line)
                receipt = submit(child, batch["offset"], batch["watermark"], batch["events"])
                print(json.dumps(receipt), flush=True)
        if name == "distributed":
            if receipt["late"] != [{"key": "west", "ts": 900, "value": 60}]:
                raise RuntimeError("expected the late west measurement")
        else:
            delivery, persisted = (root / f"{language}.log").read_text().strip().split("\t")
            expected = ("east", 1201) if name == "checkout" else ("rack1", 250)
            window, = receipt["closed"]
            if (delivery != f'{receipt["job"]}/v1/1' or json.loads(persisted) != receipt
                    or (window["key"], window["sum"]) != expected
                    or window["count"] != 2 or receipt["filtered"] != 2):
                raise RuntimeError("unexpected journal receipt")
            print(f"Acknowledged {delivery}", file=sys.stderr)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("example", choices=("distributed", "checkout", "thermal"))
    run(parser.parse_args().example)
