#!/usr/bin/env python3
"""Structural repository checks (no code is executed).

1. Every Jupyter notebook (*.ipynb) and the Kibana export parse as JSON, and
   notebooks contain a list of cells.
2. Every relative link or image in the Markdown files points to an existing
   file, and same-file anchors (#section) match a heading.

Run from the repository root: python3 .github/scripts/check_structure.py
"""
import json
import re
import sys
from pathlib import Path
from urllib.parse import unquote

ROOT = Path.cwd()
SKIP_DIRS = {".git", "target", ".ipynb_checkpoints"}
errors = []


def repo_files(pattern):
    for path in sorted(ROOT.rglob(pattern)):
        if not SKIP_DIRS.intersection(path.relative_to(ROOT).parts):
            yield path


def check_json():
    count = 0
    targets = list(repo_files("*.ipynb"))
    targets.append(ROOT / "Project/visualization/kibana_dashboard_and_visualizations.json")
    for path in targets:
        rel = path.relative_to(ROOT)
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, ValueError) as exc:
            errors.append(f"{rel}: invalid JSON ({exc})")
            continue
        if path.suffix == ".ipynb" and not isinstance(data.get("cells"), list):
            errors.append(f"{rel}: notebook has no 'cells' list")
        count += 1
    print(f"JSON: parsed {count} file(s)")


def github_slug(heading):
    text = re.sub(r"[`*_\[\]]|\(.*?\)", "", heading).strip().lower()
    text = re.sub(r"[^\w\- ]", "", text)
    return text.replace(" ", "-")


LINK = re.compile(r"!?\[[^\]]*\]\(\s*<?([^)\s>]+)>?(?:\s+\"[^\"]*\")?\s*\)")
HTML_SRC = re.compile(r"""<(?:img|a)\b[^>]*?(?:src|href)=["']([^"']+)["']""", re.I)
FENCE = re.compile(r"^(```|~~~).*?^\1", re.M | re.S)


def check_markdown_links():
    checked = 0
    for md in repo_files("*.md"):
        rel_md = md.relative_to(ROOT)
        text = md.read_text(encoding="utf-8")
        prose = FENCE.sub("", text)
        anchors = {github_slug(h) for h in re.findall(r"^#{1,6}\s+(.+?)\s*#*$", prose, re.M)}
        for target in LINK.findall(prose) + HTML_SRC.findall(prose):
            if re.match(r"^[a-z][a-z0-9+.-]*:", target, re.I):
                continue  # absolute URL (https:, mailto:, ...)
            checked += 1
            path_part, _, anchor = target.partition("#")
            path_part = unquote(path_part.split("?", 1)[0])
            if not path_part:
                if anchor and anchor not in anchors:
                    errors.append(f"{rel_md}: missing anchor #{anchor}")
                continue
            resolved = (md.parent / path_part).resolve()
            if not resolved.exists():
                errors.append(f"{rel_md}: broken link {target}")
    print(f"Markdown: checked {checked} relative link(s)")


check_json()
check_markdown_links()
if errors:
    print("\n".join(errors), file=sys.stderr)
    sys.exit(1)
print("Structural checks passed")
