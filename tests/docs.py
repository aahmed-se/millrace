"""Check local guide links, descriptors, fixtures and the documented replay exercise."""
import json
from pathlib import Path
import re
import subprocess
import tempfile
from urllib.parse import unquote

ROOT = Path(__file__).resolve().parents[1]


def check_links():
    docs = [ROOT / "README.md", ROOT / "examples/README.md", *ROOT.glob("docs/**/*.md")]
    for doc in docs:
        contents = doc.read_text()
        assert contents.count('```') % 2 == 0, doc
        for url in re.findall(r"\]\(([^)\s]+)\)", contents):
            if "://" in url:
                continue
            path, _, anchor = unquote(url).partition("#")
            target = (doc.parent / path).resolve() if path else doc
            assert target.is_relative_to(ROOT) and target.exists(), (doc, url)
            if anchor:
                titles = re.findall(r'^#+ (.+)', target.read_text(), re.M)
                slugs = {re.sub(r'[^\w -]', '', title.lower()).replace(" ", "-") for title in titles}
                assert anchor in slugs, (doc, url)
    for descriptor in ROOT.glob("examples/jobs/*.json"):
        assert json.loads(descriptor.read_text())["job"]
    for fixture in ROOT.glob("examples/data/*.ndjson"):
        rows = list(map(json.loads, fixture.read_text().splitlines()))
        assert rows and [row["offset"] for row in rows] == list(range(1, len(rows)+1))
    print(f"PASS {len(docs)} guides, internal links, job descriptors and ordered fixtures")


def replay(directory):
    def run(lines):
        data = "".join(row + "\n" for row in lines)
        result = subprocess.check_output([ROOT / ".build/millrace", "run", ROOT / "examples/jobs/local.json", directory],
                                         text=True, input=data, timeout=10)
        return list(map(json.loads, result.splitlines()))

    rows = (ROOT / "examples/data/input.ndjson").read_text().splitlines()
    a, b = run(rows[:2])
    assert a["open_count"] == 3 and b["open_count"] == 1
    assert {w["key"]: w["sum"] for w in b["closed"]} == {"east": 9, "west": 2}
    assert run(rows[1:2]) == [b]
    c, = run(rows[2:])
    assert c["closed"][0]["sum"] == 7 and c["late"] == [{"key":"west", "ts":900, "value":6}]
    d, = run(['{"offset":4,"watermark":3000,"events":[]}'])
    assert d["offset"] == 4 and not d["closed"] and d["open_count"] == 0
    print("PASS tutorial restart, idempotent replay, late event and empty watermark advance")


if __name__ == "__main__":
    check_links()
    with tempfile.TemporaryDirectory() as directory:
        replay(directory)
