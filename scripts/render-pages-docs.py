#!/usr/bin/env python3
"""Render every tracked Markdown file into the assembled Pages site's reference library."""
from argparse import ArgumentParser
from collections import defaultdict
from dataclasses import dataclass, field
from html import escape
from pathlib import Path, PurePosixPath
import posixpath
import re
import subprocess
from urllib.parse import quote, unquote, urlsplit, urlunsplit

# Adapted from dipjyotimetia/distributed-systems/scripts/render-pages-docs.py.
from markdown_it import MarkdownIt
from markdown_it.token import Token

REPO = "https://github.com/dipjyotimetia/typhon"
RAW = "https://raw.githubusercontent.com/dipjyotimetia/typhon"
IMAGE_SUFFIXES = {".png", ".jpg", ".jpeg", ".gif", ".svg", ".webp", ".avif", ".ico"}
SECTION_NAMES = {
    "": "Repository overview",
    "bench": "Benchmarks",
    "cmd": "Commands",
    "contracts": "Contracts",
    "deploy": "Deployment and demos",
    "docs": "Guides, architecture, ADRs and specifications",
    "examples": "Examples",
    "extensions": "Extensions",
    "prototypes": "Prototypes",
    "refserver": "Reference target",
}


def git(root: Path, *args: str) -> bytes:
    return subprocess.check_output(["git", "-C", str(root), *args])


def relative(origin: str, dest: str) -> str:
    return quote(posixpath.relpath(dest, posixpath.dirname(origin)), safe="/")


def heading_label(token: Token) -> str:
    return "".join(
        t.content if t.type in {"text", "code_inline", "image"} else " " if t.type == "softbreak" else ""
        for t in token.children or []
    ).strip()


def slug(label: str) -> str:
    # Match the common GitHub forms, including duplicate numbered anchors.
    return re.sub(r"[^\w -]", "", label.lower()).replace(" ", "-") or "section"


@dataclass
class Doc:
    source: str
    tokens: list[Token]
    output: str = field(init=False)
    title: str = field(init=False)
    anchors: set[str] = field(default_factory=set)
    outline: list[tuple[int, str, str]] = field(default_factory=list)

    def __post_init__(self) -> None:
        parts = PurePosixPath(self.source).with_suffix(".html").parts
        # Pages artifact tooling can omit dotfiles (including nested ones).
        # Give e.g. .claude/ a visible output path; keep its source name.
        self.output = "reference/" + "/".join("dot-" + p[1:] if p.startswith(".") else p for p in parts)
        self.title = PurePosixPath(self.source).stem.replace("-", " ")
        # Reserve wrapper IDs so a matching Markdown heading keeps the
        # published page accessible and cannot create a duplicate target.
        used = {"main", "doc-outline"}
        first_title = True
        for i, token in enumerate(self.tokens):
            if token.type != "heading_open":
                continue
            label = heading_label(self.tokens[i + 1])
            level = int(token.tag[1:])
            key = slug(label)
            anchor, repeat = key, 1
            while anchor in used:
                anchor = f"{key}-{repeat}"
                repeat += 1
            used.add(anchor)
            token.attrSet("id", anchor)
            self.anchors.add(anchor)
            if level == 1 and first_title:
                if label:
                    self.title = label
                first_title = False
                # The same title is already visible in the page header.
                # Keep its original anchor for incoming Markdown links.
                token.hidden = self.tokens[i + 1].hidden = self.tokens[i + 2].hidden = True
                token.type, token.content = "html_block", f'<span class="doc-anchor" id="{escape(anchor)}"></span>'
                self.tokens[i + 1].type, self.tokens[i + 1].children = "text", []
                self.tokens[i + 1].content = ""
                self.tokens[i + 2].type, self.tokens[i + 2].content = "text", ""
            else:
                if level == 1:
                    token.tag = self.tokens[i + 2].tag = "h2"
                if level <= 3:
                    self.outline.append((level, anchor, label or "Section"))


class Library:
    def __init__(self, root: Path, revision: str, files: set[str]) -> None:
        self.root, self.revision, self.files = root, revision, files
        self.directories = {str(parent) for name in files for parent in PurePosixPath(name).parents}
        self.markdown = MarkdownIt("commonmark", {"html": False}).enable(["table", "strikethrough"])
        self.docs: dict[str, Doc] = {}
        for name in sorted(files):
            if not name.lower().endswith(".md"):
                continue
            source = root / name
            if not source.is_file() or source.is_symlink() or not source.resolve().is_relative_to(root):
                raise ValueError(f"expected a regular tracked Markdown file: {name}")
            self.docs[name] = Doc(name, self.markdown.parse(source.read_text(encoding="utf-8-sig")))
        self.readmes = {posixpath.dirname(name) or ".": d for name, d in self.docs.items()
                        if posixpath.basename(name).lower() == "readme.md"}

    def github(self, path: str, query: str = "", frag: str = "") -> str:
        is_dir = path in self.directories
        target = f"{REPO}/{'tree' if is_dir else 'blob'}/{self.revision}/{quote(path if path != '.' else '', safe='/')}"
        return urlunsplit((*urlsplit(target)[:3], query, frag))

    def resolve(self, doc: Doc, href: str, *, image: bool = False) -> str:
        url = urlsplit(href)
        path = unquote(url.path)
        if url.scheme or url.netloc:
            if url.scheme == "https" and url.netloc == "github.com":
                m = re.fullmatch(r"/dipjyotimetia/typhon/(?:blob|tree)/main/(.*)", path)
                if not m:
                    return href
                target = posixpath.normpath(m.group(1))
            else:
                return href
        else:
            if path.startswith("/"):
                # A repository-root link must not escape the Pages project prefix.
                target = posixpath.normpath(path.lstrip("/"))
            else:
                target = posixpath.normpath(posixpath.join(posixpath.dirname(doc.source), path)) if path else doc.source
        if target == ".." or target.startswith("../"):
            return self.github(doc.source)
        if image and target in self.files and PurePosixPath(target).suffix.lower() in IMAGE_SUFFIXES:
            # Images remain at the same source revision. Do not serve
            # repository SVGs/attachments as same-origin executable pages.
            return f"{RAW}/{self.revision}/{quote(target, safe='/')}"
        candidate = self.docs.get(target) or self.readmes.get(target)
        frag = unquote(url.fragment)
        if candidate and (not frag or frag in candidate.anchors):
            dest = relative(doc.output, candidate.output)
            if target == doc.source and frag and not url.query:
                dest = ""
            return urlunsplit(("", "", dest, url.query, quote(frag, safe="-_")))
        # Code, downloads, and fragments not on the rendered page retain a
        # source link instead of pointing to a nonexistent Pages URL.
        return self.github(target, url.query, url.fragment)

    def render_doc(self, doc: Doc) -> str:
        transformed = []
        for token in doc.tokens:
            for part in token.children or []:
                if part.type in {"link_open", "image"}:
                    key = "src" if part.type == "image" else "href"
                    if original := part.attrGet(key):
                        part.attrSet(key, self.resolve(doc, original, image=key == "src"))
                    if key == "src":
                        part.attrSet("loading", "lazy")
                        part.attrSet("referrerpolicy", "no-referrer")
            if token.type == "table_open":
                transformed.append(Token("html_block", "", 0, content='<div class="doc-table" role="region" aria-label="Scrollable table" tabindex="0">'))
            transformed.append(token)
            if token.type == "table_close":
                transformed.append(Token("html_block", "", 0, content="</div>"))
        body = self.markdown.renderer.render(transformed, self.markdown.options, {})
        toc = "".join(f'<li><a href="#{quote(anchor, safe="-_")}">{escape(label)}</a></li>' for _, anchor, label in doc.outline)
        nav = f'<details class="doc-toc" id="doc-outline"><summary>On this page</summary><ol>{toc}</ol></details>' if toc else ""
        return shell(doc.output, doc.title, f'''
<header class="doc-head">
  <p class="kicker">Reference library</p>
  <h1>{escape(doc.title)}</h1>
  <p class="doc-meta"><code>{escape(doc.source)}</code> · <a href="{escape(self.github(doc.source))}">View source on GitHub</a></p>
</header>
{nav}
<article class="doc-body">
{body}
</article>''')

    def render_index(self) -> str:
        output = "reference/index.html"
        sections = defaultdict(list)
        for doc in self.docs.values():
            group = doc.source.split("/")[0] if "/" in doc.source else ""
            sections[group].append(
                f'<li><a href="{relative(output, doc.output)}">{escape(doc.title)}</a><small>{escape(doc.source)}</small></li>'
            )
        contents = []
        for key in sorted(sections, key=lambda name: (name not in ("", "docs"), name)):
            label = SECTION_NAMES.get(key, key)
            contents.append(f'<section class="library-group"><h2>{escape(label)}</h2><ul>{"".join(sections[key])}</ul></section>')
        count = len(self.docs)
        return shell(output, "Markdown library", f'''
<header class="doc-head">
  <p class="kicker">Documentation</p>
  <h1>Markdown library</h1>
  <p>All {count} tracked Markdown files, including deployment guides, ADRs and specs. New to Typhon? <a href="../index.html#quickstart">Run the localhost lab first</a>.</p>
</header>
{"".join(contents)}''')

    def write(self, destination: Path) -> None:
        outputs = {doc.output for doc in self.docs.values()}
        if len(outputs) != len(self.docs) or "reference/index.html" in outputs:
            raise ValueError("Markdown filenames collide with generated Pages URLs")
        for doc in self.docs.values():
            page = destination / doc.output
            page.parent.mkdir(parents=True, exist_ok=True)
            page.write_text(self.render_doc(doc), encoding="utf-8")
        (destination / "reference/index.html").write_text(self.render_index(), encoding="utf-8")


def shell(page: str, title: str, content: str) -> str:
    return f'''<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>{escape(title)} | Typhon</title>
  <link rel="stylesheet" href="{relative(page, "site.css")}">
</head>
<body>
<a class="skip" href="#main">Skip to content</a>
<header class="nav">
  <div class="container nav__inner">
    <a class="wordmark" href="{relative(page, "index.html")}">Typhon</a>
    <nav class="site-nav" aria-label="Main">
      <a href="{relative(page, "index.html")}#quickstart">Quickstart</a>
      <a href="{relative(page, "reference/index.html")}">Markdown library</a>
    </nav>
  </div>
</header>
<main id="main" class="container reference" tabindex="-1">
{content}
</main>
</body>
</html>
'''


def main() -> None:
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("destination", type=Path, help="assembled Pages site (contains assets/)")
    parser.add_argument("--repo-root", type=Path, default=Path(__file__).resolve().parent.parent)
    args = parser.parse_args()
    root = args.repo_root.resolve()
    files = set(git(root, "ls-files", "-z").decode("utf-8").rstrip("\0").split("\0"))
    revision = git(root, "rev-parse", "HEAD").decode().strip()
    library = Library(root, revision, files)
    library.write(args.destination)
    print(f"Rendered {len(library.docs)} tracked Markdown files to the Pages library.")


if __name__ == "__main__":
    main()
