"""Exercise fluent job definitions, real worker processes and the monitor HTTP surface."""
import contextlib
import json
import sys
import tempfile
import threading
import time
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import urlopen

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "web"))
from server import Handler, Monitor, ThreadingHTTPServer
from sources import catalog
from live import applications, pipeline, submit


def row(key, value):
    return dict(key=key, ts=110, value=value)


def attached_sinks():
    with tempfile.TemporaryDirectory() as tmp, contextlib.ExitStack() as stack:
        root = Path(tmp)
        for language, name, event, total in [
            ("python", "checkout-revenue", row("east/one/10", 1000), 900),
            ("java", "thermal-alerts", row("a/one", 2120), 200),
            ("blood", "grid-usage", row("east/m1", 18), 180),
        ]:
            child = pipeline(stack, root, ["local"], language, attached=True)
            job = json.loads((root / f"{name}.json").read_text())
            sink, = (item for item in job["labels"] if item["operator"] == "@sink")
            assert sink["name"] == "Local journal" and not sink.get("stream")
            assert job["sink"]["name"] == "journal"
            result = submit(child, 1, 10000, [event])
            assert result["closed"][0]["sum"] == total
            assert submit(child, 1, 10000, [event]) == result
            records = (root / (language + ".log")).read_text().splitlines()
            assert len(records) == 1
            delivery, saved = records[0].split("\t", 1)
            assert delivery == f"{name}/v1/1" and json.loads(saved) == result
    print("PASS Blood, Python and Java attached .to(sink) operators and replay")


def run():
    with tempfile.TemporaryDirectory() as tmp, contextlib.ExitStack() as stack:
        checkout, thermal, grid = stack.enter_context(applications(tmp, automatic=False))
        monitor = Monitor(Path(tmp))
        web = stack.enter_context(ThreadingHTTPServer(("127.0.0.1", 0), Handler))
        web.monitor = monitor
        web.sources = catalog(None)
        threading.Thread(target=web.serve_forever, daemon=True).start()
        stack.callback(web.shutdown)
        base = f"http://127.0.0.1:{web.server_port}"
        with urlopen(base + "/api/sources?path=/etc/passwd", timeout=5) as response:
            assert response.read() == b"[]"
        web.sources = catalog(ROOT / "dashboard.sources.json")
        with urlopen(base + "/api/sources", timeout=5) as response:
            entries = json.load(response)
        assert len(entries) == 22
        for item in entries:
            lines = (ROOT / item["file"]).read_text().splitlines()
            first = item["first"] - 1
            assert item["symbol"] in lines[first]
            assert item["code"].splitlines()[0] == lines[first].strip()
        snippets = {x["symbol"]: x["code"] for x in entries}
        assert "100 - pct" in snippets["ApplyDiscount"] and "ByRegion" not in snippets["ApplyDiscount"]
        assert "Math.round" in snippets["ToCelsius"] and "Above" not in snippets["ToCelsius"]
        assert "e.value * 10" in snippets["watt_hours"] and "Fs.sync" in snippets["write"]
        assert "late.push" in snippets["reduce"]
        # Inputs intentionally include sensitive-looking sentinel keys. The monitor omits them.
        orders = [row(" EAST /private-shop/10", 1000), row("east/b/25", 401),
                  row("west/c/105", 500), row("invalid", 100)]
        probes = [row("Rack1/p1", 2120), row("rack1/p2", 1850), row("x/p3", 1760), row("x/p4", 7000)]
        c = submit(grid, 1, 5000, [row("east/m1", 18), row("east/m2", 7)])
        assert c["closed"] == [dict(key="east", start=0, end=5000, count=2, sum=250)]
        a = submit(checkout, 1, 5000, orders)
        b = submit(thermal, 1, 10000, probes)
        assert a["closed"] == [dict(key="east", start=0, end=5000, count=2, sum=1201)]
        assert b["closed"] == [dict(key="rack1", start=0, end=10000, count=2, sum=250)]
        assert a["filtered"] == b["filtered"] == 2
        monitor.sample()
        # Replay must not inflate the graph or cumulative counters.
        assert submit(checkout, 1, 5000, orders) == a
        submit(thermal, 2, 20000, [dict(key="rack1/p22", ts=10001, value=1900)])
        time.sleep(.03)
        monitor.sample()
        with urlopen(base + "/api/jobs", timeout=5) as response:
            raw = response.read()
        assert b"private-shop" not in raw and b"rack1" not in raw
        p, g, j = json.loads(raw)["jobs"]
        assert g["job"]["job"] == "grid-usage"
        for sample, operator, name, stream in [(p, "net-cents", "Net cents", "orders.net"),
                                              (g, "watt-hours", "Watt hours", "usage.wh"),
                                              (j, "above-80c", "Above 80°C", "alerts.hot")]:
            labels = {l["operator"]: l for l in sample["job"]["labels"]}
            assert labels[operator] == dict(operator=operator, name=name, stream=stream)
            assert labels["@window"]["stream"]
        assert {op["runtime"] for op in g["job"]["stages"]} == {"Blood"}
        assert len(p["job"]["stages"]) == 4 and len(j["job"]["stages"]) == 5
        assert [op["kind"] for op in p["job"]["stages"]] == ["map", "filter", "map", "keyBy"]
        assert [op["kind"] for op in j["job"]["stages"]] == ["filter", "map", "filter", "map", "keyBy"]
        assert [(v["input"], v["output"]) for v in p["trace"]] == [(4, 3), (3, 2), (2, 2), (2, 2)]
        assert len(j["trace"]) == 5 and all(v["elapsed_us"] >= 0 for v in j["trace"])
        assert p["totals"]["input"] == 4 and j["totals"]["input"] == 5
        assert p["history"][-1][1] == 0 and j["history"][-1][1] > 0
        assert j["status"] == "running" and not j["unacked"]
        with urlopen(base + "/dashboard.wasm", timeout=5) as resp:
            assert resp.headers["Content-Type"] == "application/wasm"
            assert resp.read(4) == b"\x00asm"
        for route in ("/", "/app.js", "/wasm.mjs", "/style.css"):
            with urlopen(base + route, timeout=5) as resp:
                assert resp.status == 200 and len(resp.read()) > 100
        try:
            urlopen(base + "/checkout-revenue/latest", timeout=5)
        except HTTPError as error:
            assert error.code == 404
        else:
            raise AssertionError("checkpoint URL was served")
        print("PASS Blood, Python and Java composed pipelines, window values, metadata-only HTTP API, rate and replay")


if __name__ == "__main__":
    run()
    attached_sinks()
