"""Build an explicit source catalog once at startup. No request supplies a path."""
import ast
import json
from pathlib import Path
import re
import textwrap

LANGUAGES = {".blood": "Blood", ".java": "Java", ".py": "Python"}


def bounds(text, extension, symbol):
    if not re.fullmatch(r"[A-Za-z_][A-Za-z_0-9]*", symbol):
        raise ValueError(f"invalid source symbol {symbol}")
    if extension == ".py":
        matches = [n for n in ast.parse(text).body
                   if isinstance(n, (ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef)) and n.name == symbol]
        if len(matches) == 1:
            node = matches[0]
            return (node.decorator_list or [node])[0].lineno, node.end_lineno
    else:
        # The demo's braced declarations end on a line of their own at the
        # same indentation. Use explicit line ranges for other coding styles.
        keyword = "class" if extension == ".java" else "fn"
        start = re.compile(r"^([ \t]*)(?:\w+[ \t]+)*" + keyword + r"[ \t]+" + symbol + r"\b")
        lines = text.splitlines()
        matches = [(i, m.group(1)) for i, line in enumerate(lines) if (m := start.match(line))]
        if len(matches) == 1:
            i, indent = matches[0]
            for j in range(i + 1, len(lines)):
                if lines[j].rstrip() == indent + "}":
                    return i + 1, j + 1
    raise ValueError(f"missing or ambiguous source symbol {symbol}")


def catalog(manifest: Path | None) -> bytes:
    if manifest is None:
        return b"[]"
    root = manifest.resolve().parent
    sources, seen = [], set()
    for spec in json.loads(manifest.read_text(encoding="utf-8")):
        for node, entry in spec["nodes"].items():
            key = (spec["job"], spec["revision"], node)
            if key in seen:
                raise ValueError(f"duplicate source entry {key}")
            seen.add(key)
            file, symbol, *span = entry
            path = (root / file).resolve(strict=True)
            if (not path.is_relative_to(root) or path.suffix not in LANGUAGES
                    or not path.is_file() or path.stat().st_size > 2**20):
                raise ValueError("source must be a project .py, .java or .blood file up to 1 MiB")
            text = path.read_text(encoding="utf-8")
            lines = text.splitlines()
            first, last = span or bounds(text, path.suffix, symbol)
            if not 1 <= first <= last <= len(lines) or last - first >= 500:
                raise ValueError(f"invalid source line range for {symbol}")
            code = textwrap.dedent("\n".join(lines[first-1:last]))
            sources.append(dict(job=key[0], revision=key[1], node=node, file=str(path.relative_to(root)),
                                symbol=symbol, language=LANGUAGES[path.suffix], first=first, code=code))
    body = json.dumps(sources, ensure_ascii=False, separators=(",", ":")).encode()
    if len(body) > 2**20:
        raise ValueError("source catalog exceeds 1 MiB")
    return body
