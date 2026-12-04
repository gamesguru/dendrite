#!/usr/bin/env python3
"""List the oasis landing-page offerings for quotation and attribution review."""

import json
import pathlib
import re


TEMPLATE = (
    pathlib.Path(__file__).resolve().parent.parent / "setup/base/static/index.gotmpl"
)
ENTRY = re.compile(
    r"""\{\s*text:\s*("(?:\\.|[^"\\])*")\s*,\s*"""
    r"""source:\s*("(?:\\.|[^"\\])*")\s*,\s*"""
    r"""tradition:\s*("(?:\\.|[^"\\])*"),?\s*\}""",
    re.DOTALL,
)


def main() -> None:
    """Print every landing-page offering with its source and tradition."""
    template = TEMPLATE.read_text(encoding="utf-8")
    start = template.index("var offerings = [")
    end = template.index("];", start)
    entries = ENTRY.findall(template[start:end])

    if not entries:
        raise SystemExit("No offerings found; the template format may have changed.")

    print(f"# Oasis offerings ({len(entries)})\n")
    for number, (text, source, _tradition) in enumerate(entries, start=1):
        author = json.loads(source).split(" · ", maxsplit=1)[0]
        print(f"{number}. “{json.loads(text)}” — {author}")


if __name__ == "__main__":
    main()
