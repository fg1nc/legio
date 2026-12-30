"""Check that the PR documents the five answers. Their merits remain a review decision."""

import argparse
import json
import os
from pathlib import Path
import re
import subprocess
import urllib.request


def needs_review(base):
    # A move out of the core must still count as a deletion in the core.
    diff = subprocess.check_output(["git", "diff", "--no-renames", "--name-status", "-z", base, "HEAD", "--"])
    fields = diff.removesuffix(b"\0").split(b"\0")
    for status, path in zip(fields[::2], fields[1::2]):
        if path.startswith((b"legio-core/", b"legio-api/")):
            return True
        # Legio subprojects live at the root. Nested qualification builds are consumers.
        if status == b"A" and re.fullmatch(rb"[^/]+/build\.gradle(?:\.kts)?", path):
            return True
    return False


def filled(text):
    answer = text.strip(" \t*_`.-…")
    return answer.casefold() not in ("", "todo", "tbd", "à compléter", "réponse", "?")


def missing_answers(body):
    body = re.sub(r"<!--.*?(?:-->|\Z)", "", body, flags=re.S)
    section = False
    fence = None
    columns = 0
    missing = set(range(1, 6))
    for line in body.splitlines():
        line = line.strip()
        # Samples in code fences are not review answers.
        if fence:
            if line.startswith(fence) and not line.rstrip(fence[0]):
                fence = None
            continue
        if start := re.match(r"`{3,}|~{3,}", line):
            fence = start[0]
            continue
        if re.match(r"^#{1,6}\s+", line):
            columns = 0
            section = bool(re.fullmatch(r"#{1,6}\s+Modularité", line, re.I))
            continue
        if not section:
            continue
        # A table can have separate answers for a core SPI and its provider.
        if line.startswith("|"):
            cells = re.split(r"(?<!\\)\|", line[1:].removesuffix("|"))
            number = re.match(r"\s*([1-5])(?:[.)]|\s|$)", cells[0])
            if not number:
                columns = len(cells)
            elif len(cells) >= max(2, columns) and all(filled(c) for c in cells[1:]):
                missing.discard(int(number[1]))
        else:
            # Also accept the numbered answers used by previous contributions.
            item = re.match(r"([1-5])[.)]\s+(.+)", line)
            if item and filled(item[2].rsplit("?", 1)[-1]):
                missing.discard(int(item[1]))
    return sorted(missing)


def review_body(event):
    if "pull_request" in event:
        return event["pull_request"]["body"] or ""

    # With merge commits, HEAD^1 already contains earlier entries in the queue.
    # Only the PR at the tip of this merge group must document this diff.
    ref = event["merge_group"]["head_ref"]
    entry = re.search(r"/pr-([0-9]+)-[0-9a-f]+$", ref)
    if not entry:
        raise SystemExit(f"Référence de file de fusion inconnue : {ref}")
    url = f"{os.environ['GITHUB_API_URL']}/repos/{os.environ['GITHUB_REPOSITORY']}/pulls/{entry[1]}"
    request = urllib.request.Request(url, headers={"Authorization": f"Bearer {os.environ['GH_TOKEN']}"})
    with urllib.request.urlopen(request, timeout=30) as response:
        return json.load(response)["body"] or ""


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base", required=True, help="Git revision to compare with HEAD")
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument("--event", type=Path, help="pull_request or merge_group event JSON")
    source.add_argument("--body", type=Path, help="PR description in Markdown")
    args = parser.parse_args()
    if not needs_review(args.base):
        print("Revue de modularité non requise pour ces fichiers.")
        return
    if args.event:
        body = review_body(json.loads(args.event.read_text(encoding="utf-8")))
    else:
        body = args.body.read_text(encoding="utf-8")
    missing = missing_answers(body)
    if missing:
        numbers = ", ".join(map(str, missing))
        raise SystemExit(
            f"Compléter les réponses {numbers} sous « ### Modularité » dans la description de la PR. "
            "Voir .github/pull_request_template.md et docs/guidelines/modularity.md (§6)."
        )
    print("Cinq réponses présentes. La décision sur leur contenu revient à la revue.")


if __name__ == "__main__":
    main()
