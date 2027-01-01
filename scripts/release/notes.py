"""The release notes of a version, read from the changelog: python3 -B scripts/release/notes.py <version>

The release page is in French, so it takes docs/CHANGELOG.fr.md. GitHub reads the relative links of a
release from the root of the repository: the links of the changelog are rewritten from there. Prints
nothing when the changelog has no section for the version.
"""
import posixpath
import re
import sys
from pathlib import Path

CHANGELOG = "docs/CHANGELOG.fr.md"
# The same notes in the other language: tag.py asks for both.
CHANGELOGS = (CHANGELOG, "docs/CHANGELOG.md")


def section(text, version):
    """What the changelog says under '## <version>', an empty string when it says nothing."""
    found = re.search(rf"(?ms)^## {re.escape(version)}\r?$(.*?)(?=^## |\Z)", text)
    return found[1].strip() if found else ""


def from_root(text):
    def link(match):
        target = match[1]
        if re.match(r"[a-z][a-z0-9+.-]*:", target):
            return match[0]
        path, mark, anchor = target.partition("#")
        path = posixpath.normpath(posixpath.join(posixpath.dirname(CHANGELOG), path)) if path else CHANGELOG
        return f"]({path}{mark}{anchor})"

    return re.sub(r"\]\(([^)\s]+)\)", link, text)


if __name__ == "__main__":
    root = Path(__file__).resolve().parents[2]
    notes = section((root / CHANGELOG).read_text(encoding="utf-8"), sys.argv[1])
    if notes:
        print(from_root(notes))
