#!/usr/bin/env python3
"""Check path and fragment references inside an assembled GitHub Pages site."""
# Adapted from dipjyotimetia/distributed-systems/scripts/check-pages.py.
from collections import Counter
from html.parser import HTMLParser
from pathlib import Path
from urllib.parse import unquote, urlsplit
import argparse


class Page(HTMLParser):
    def __init__(self, path: Path):
        super().__init__()
        self.ids: Counter[str] = Counter()
        self.refs: list[tuple[int, str]] = []
        self.feed(path.read_text(encoding="utf-8"))

    def handle_starttag(self, tag, attrs):
        for key, value in attrs:
            if key == "id" and value:
                self.ids[value] += 1
            if key in {"href", "src"} and value:
                self.refs.append((self.getpos()[0], value))


def check(root: Path) -> list[str]:
    root = root.resolve()
    errors = []
    pages = {path: Page(path) for path in root.rglob("*.html")}
    if root / "index.html" not in pages:
        errors.append("index.html is missing from the assembled site")
    for path, page in sorted(pages.items()):
        rel = path.relative_to(root)
        for name, count in page.ids.items():
            if count > 1:
                errors.append(f"{rel}: duplicate id {name!r}")
        for line, value in page.refs:
            try:
                url = urlsplit(value)
            except ValueError as exc:
                errors.append(f"{rel}:{line}: invalid URL {value!r}: {exc}")
                continue
            if url.scheme or url.netloc:
                continue  # External references are not a release dependency.
            link = unquote(url.path)
            if link.startswith("/"):
                errors.append(f"{rel}:{line}: root-relative URL escapes the repository Pages prefix: {value}")
                continue
            dest = (path.parent / link).resolve() if link else path
            if not dest.is_relative_to(root):
                errors.append(f"{rel}:{line}: path outside site: {value}")
                continue
            if dest.is_dir():
                dest /= "index.html"
            if not dest.is_file():
                errors.append(f"{rel}:{line}: missing file: {value}")
                continue
            frag = unquote(url.fragment)
            if frag and dest in pages and frag not in pages[dest].ids:
                errors.append(f"{rel}:{line}: missing fragment: {value}")
    return errors


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    args = parser.parse_args()
    problems = check(args.root)
    if problems:
        raise SystemExit("\n".join(problems))
    print("Pages files, relative links, IDs and fragments passed.")
