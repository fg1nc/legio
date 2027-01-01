"""Checks the Markdown files of the repository: relative links, anchors and bilingual pairs.

A page written in two languages is a pair: <name>.md in English and <name>.fr.md in French.
The two files of a pair must keep the same outline: headings, code blocks, table rows and links.
Their lists must be written so that the documentation site shows them as GitHub does.

Usage: python3 -B scripts/ci/docs_links.py [repository root]
"""

from collections import Counter
from pathlib import Path
import re
import subprocess
import sys
import unicodedata
from urllib.parse import unquote

FENCE = re.compile(r"^(```|~~~)(.*)$")
LINK = re.compile(r"\]\(\s*<?([^)\s>]+)>?(?:\s+\"[^\"]*\")?\s*\)")
HEADING = re.compile(r"^(#{1,6})\s+(.+?)\s*#*$")
ITEM = re.compile(r" *([-*+]|\d+[.)]) ")


def slug(title):
    """The anchor GitHub gives to a heading."""
    title = re.sub(r"!?\[([^\]]*)\]\([^)]*\)", r"\1", title)
    title = re.sub(r"<[^>]+>", "", title).replace("`", "").replace("*", "")
    kept = []
    for char in title.strip().lower():
        category = unicodedata.category(char)
        if char in "-_" or category[0] in "LN" or category == "Mn":
            kept.append(char)
        elif char == " ":
            kept.append("-")
    return "".join(kept)


def outline(text):
    """Headings, code fences, table rows and link targets of a page, code blocks left out."""
    headings, fences, links, rows, keys = [], [], [], 0, []
    fence = None
    for line in text.split("\n"):
        mark = FENCE.match(line)
        if mark:
            if fence is None:
                fence = mark[1]
                fences.append(mark[2].strip())
            elif mark[1] == fence and not mark[2].strip():
                fence = None
            continue
        if fence:
            continue
        heading = HEADING.match(line)
        if heading:
            headings.append((len(heading[1]), heading[2]))
        if line.startswith("|"):
            rows += 1
            # A first cell made of one code word names something: a demo, a setting, a command.
            # Each language has its own words between angle brackets: <clé> and <key>.
            key = re.match(r"\|\s*(`[^`\s]+`)\s*\|", line)
            if key:
                keys.append(re.sub(r"<[^<>]+>", "<>", key[1]))
        links += LINK.findall(re.sub(r"`[^`\n]*`", "", line))
    return headings, fences, links, rows, keys


def anchors(text):
    ids = set(re.findall(r'<a\s+(?:id|name)="([^"]+)"', text))
    seen = Counter()
    for _, title in outline(text)[0]:
        name = slug(title)
        ids.add(f"{name}-{seen[name]}" if seen[name] else name)
        seen[name] += 1
    return ids


def broken_links(root, files):
    """Relative links whose file or anchor does not exist."""
    texts = {file: file.read_text(encoding="utf-8") for file in files}
    known = {file: anchors(text) for file, text in texts.items()}
    for file, text in texts.items():
        for target in outline(text)[2]:
            if re.match(r"[a-z][a-z0-9+.-]*:", target):
                continue
            path, _, fragment = target.partition("#")
            destination = file if not path else (file.parent / unquote(path)).resolve()
            name = file.relative_to(root)
            if not destination.exists():
                yield f"{name} : le fichier de « {target} » n’existe pas"
            elif fragment and destination in known and unquote(fragment).lower() not in known[destination]:
                yield f"{name} : l’ancre de « {target} » n’existe pas"


def pair_differences(english, french):
    """What differs between the outlines of the two files of a pair."""
    headings, fences, links, rows, keys = outline(english)
    headings_fr, fences_fr, links_fr, rows_fr, keys_fr = outline(french)
    if [level for level, _ in headings] != [level for level, _ in headings_fr]:
        position = next((i for i, (a, b) in enumerate(zip(headings, headings_fr)) if a[0] != b[0]),
                        min(len(headings), len(headings_fr)))
        titles = [side[position][1] if position < len(side) else "fin du fichier" for side in (headings, headings_fr)]
        yield f"titres : {len(headings)} et {len(headings_fr)}, écart à « {titles[0]} » / « {titles[1]} »"
    if fences != fences_fr:
        yield f"blocs de code : {len(fences)} et {len(fences_fr)}, ou langages différents"
    if rows != rows_fr:
        yield f"lignes de tableau : {rows} et {rows_fr}"
    if keys != keys_fr:
        only = sorted(set(keys) ^ set(keys_fr))
        yield "premières cellules de tableau : " + (", ".join(only[:5]) if only else "ordre différent")

    def targets(found):
        # A page links to the version of its own language: compare the pages, not the languages.
        # Links that leave the repository may differ: a badge, a translated page.
        return Counter(re.sub(r"\.fr\.md$", ".md", target.partition("#")[0]) for target in found
                       if target.partition("#")[0] and not re.match(r"[a-z][a-z0-9+.-]*:", target))
    difference = (targets(links) - targets(links_fr)) + (targets(links_fr) - targets(links))
    if difference:
        yield "liens : " + ", ".join(sorted(difference)[:5])


def list_problems(text):
    """Lines whose list the documentation site would not show as GitHub does, each with the remedy.

    The site reads lists more strictly than GitHub. What belongs to a list item (a nested list, a code
    block, a paragraph after an empty line) is indented by four spaces per level. An empty line comes
    before a list, and before the item that follows such a block.
    """
    fence = None
    previous = ""
    first, first_is_item = 0, False  # the line that follows the last empty one: its indentation, its kind
    for number, line in enumerate(text.split("\n"), 1):
        indent = len(line) - len(line.lstrip(" "))
        mark = FENCE.match(line.lstrip(" "))
        if fence is None and line.strip():
            item = bool(ITEM.match(line))
            start = not previous.strip()
            if start:
                first, first_is_item = indent, item
            if indent % 4 and (mark or item or start):
                yield number, "indentez de quatre espaces par niveau de liste"
            elif item and not start and not (first_is_item and indent >= first):
                yield number, "laissez une ligne vide avant cet élément de liste"
                first, first_is_item = indent, True  # the items that follow it are in order
        if mark and fence is None:
            fence = mark[1]
        elif mark and mark[1] == fence and not mark[2].strip():
            fence = None
        if fence is None or mark:
            previous = line


def check(root):
    listed = subprocess.check_output(["git", "-C", str(root), "ls-files", "-z", "*.md"]).decode().split("\0")
    files = [root / name for name in listed if name and (root / name).is_file()]
    problems = list(broken_links(root, files))
    for french in files:
        if not french.name.endswith(".fr.md"):
            continue
        english = french.with_name(french.name.removesuffix(".fr.md") + ".md")
        name = french.relative_to(root)
        if english not in files:
            problems.append(f"{name} : la version anglaise {english.name} manque")
            continue
        problems += [f"{english.relative_to(root)} et {french.name} : {difference}" for difference in
                     pair_differences(english.read_text(encoding="utf-8"), french.read_text(encoding="utf-8"))]
        problems += [f"{page.relative_to(root)}:{number} : {remedy}" for page in (english, french)
                     for number, remedy in list_problems(page.read_text(encoding="utf-8"))]
    return len(files), problems


if __name__ == "__main__":
    count, found = check(Path(sys.argv[1] if len(sys.argv) > 1 else ".").resolve())
    for problem in found:
        print(problem)
    print(f"{count} fichiers Markdown, {len(found)} problème(s)")
    sys.exit(1 if found else 0)
