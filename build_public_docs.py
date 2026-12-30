"""Cloudflare Pages • Legio

Build from repository root with Python 3.11 or 3.12:
    python -m pip install mkdocs-material==9.6.14 && python build_public_docs.py
Output directory: public-docs
Production branch: main. Attach docs.getlegio.dev in Pages before adding its CNAME.
The site holds only the pages listed below, named by their path under docs/. A guide keeps
its file name as address, an example is served under examples/. The site is in French: a page
that has a French translation next to it (<name>.fr.md) is published from that file, under <name>.
"""

import json
import posixpath
import re
import subprocess
import sys
from markdown.extensions.toc import slugify
from pathlib import Path
from tempfile import TemporaryDirectory

ROOT = Path(__file__).resolve().parent
SOURCE = ROOT / "docs"
SECTIONS = {
    "Découvrir Legio": {
        "Premier cluster": "guides/getting-started.md",
        "Modules": "guides/modules.md",
        "Données": "guides/data.md",
        "Calcul distribué": "guides/compute.md"
    },
    "Exemples": {
        "Lancer les démos": "examples/demos.md",
        "Rostra": "examples/rostra.md",
        "Clients HTTP": "examples/http-clients.md"
    },
    "Administrer un cluster": {
        "Sauvegarde et restauration": "guides/persistence.md",
        "Nœuds de confiance": "guides/trusted-nodes.md",
        "Kubernetes": "guides/kubernetes.md",
        "Maintenance": "guides/maintenance.md",
        "Diagnostic": "guides/operations.md"
    },
    "Superviser": {
        "Métriques": "guides/metrics-grafana.md",
        "Journaux": "guides/logs-grafana.md",
        "Traces": "guides/traces-grafana.md"
    }
}
# Source path under docs/ -> address of the page on the site.
PAGES = {source: source.removeprefix("guides/") for pages in SECTIONS.values() for source in pages.values()}
# Former page names, each served as a redirection to the page that replaced it.
MOVED = {"demarrage": "getting-started", "donnees": "data", "calcul": "compute", "persistance": "persistence",
         "exploitation": "operations", "metriques-grafana": "metrics-grafana"}
INTRO = """# Guide de Legio

Legio est une grille de données et de calcul distribuée pour la JVM. Pour l’essayer, il vous faut Docker et cinq minutes. Deux serveurs démarrent sur votre machine. Vous écrivez une valeur sur l’un, vous la lisez sur l’autre, puis vous arrêtez un serveur sans la perdre.

[Lancer mon premier cluster](getting-started.md){ .md-button .md-button--primary }
[Code source ↗](https://github.com/fg1nc/legio){ .md-button }

## Choisir un guide

- **Développer une application** — [Partager des données](data.md) puis [distribuer un calcul](compute.md).
- **Déployer un cluster** — [Définir les nœuds de confiance](trusted-nodes.md) puis [installer Legio sur Kubernetes](kubernetes.md).
- **Préparer une reprise** — [Sauvegarder et restaurer les données](persistence.md) et [diagnostiquer un incident](operations.md).
- **Voir Legio à l’œuvre** — [Lancer une démo par fonction](examples/demos.md) ou [appeler un serveur en HTTP depuis six langages](examples/http-clients.md).

[Site de Legio](https://getlegio.dev/) · [Journal des versions](https://github.com/fg1nc/legio/blob/main/CHANGELOG.md)
"""


def public_links(body, source):
    """Rewrites the links of the page read from `source` (a path under docs/) for the site."""
    here = posixpath.dirname(PAGES[source])

    def public_link(match):
        label, target = match.groups()
        if target.startswith("#"):
            return f"[{label}](#{slugify(target[1:], '-')})"
        if target.startswith(("https:", "http:", "mailto:")):
            return match.group()
        path, _, anchor = target.partition("#")
        path = posixpath.normpath(posixpath.join(posixpath.dirname(source), path))
        page = PAGES.get(path.removesuffix(".fr.md") + ".md" if path.endswith(".fr.md") else path)
        if page:
            page = posixpath.relpath(page, here or ".")
            return f"[{label}]({page}#{slugify(anchor, '-')})" if anchor else f"[{label}]({page})"
        # Keep references to unpublished repository files as plain text.
        return label

    return re.sub(r"\[([^\]\n]+)\]\(([^)\n]+)\)", public_link, body)


def build():
    with TemporaryDirectory() as temp:
        docs = Path(temp) / "docs"
        docs.mkdir()
        home = INTRO
        nav = [{"Accueil": "index.md"}]
        for section, pages in SECTIONS.items():
            home += f"\n## {section}\n\n"
            nav.append({section: [{title: PAGES[source]} for title, source in pages.items()]})
            for title, source in pages.items():
                page = PAGES[source]
                file = SOURCE / source
                french = file.with_suffix(".fr.md")
                if french.exists():
                    file = french
                if file.is_symlink() or file.resolve().parent != (SOURCE / source).resolve().parent:
                    raise ValueError(source)
                body = file.read_text(encoding="utf-8")
                body = re.sub(r"^\[Guide de Legio\].*?\n\n", "", body)
                (docs / page).parent.mkdir(exist_ok=True)
                (docs / page).write_text(public_links(body, source), encoding="utf-8")
                home += f"- [{title}]({page})\n"
        (docs / "index.md").write_text(home, encoding="utf-8")
        config = {
            "site_name": "Legio · Documentation",
            "site_url": "https://docs.getlegio.dev/",
            "site_dir": str(ROOT / "public-docs"),
            "nav": nav,
            "validation": {"links": {"anchors": "warn"}},
            "theme": {
                "name": "material", "language": "fr", "font": False,
                "features": ["content.code.copy", "navigation.top", "navigation.expand"],
                "palette": [
                    {"scheme": scheme, "primary": "indigo", "accent": "blue",
                     "toggle": {"icon": icon, "name": label}}
                    for scheme, icon, label in [
                        ("default", "material/weather-night", "Mode sombre"),
                        ("slate", "material/weather-sunny", "Mode clair"),
                    ]
                ],
            },
            "plugins": [{"search": {"lang": "fr"}}],
            "markdown_extensions": ["attr_list", "tables", "pymdownx.highlight",
                                    "pymdownx.superfences", "pymdownx.inlinehilite",
                                    {"toc": {"permalink": True}}],
        }
        path = Path(temp) / "mkdocs.yml"
        path.write_text(json.dumps(config), encoding="utf-8")
        subprocess.run([sys.executable, "-m", "mkdocs", "build", "--strict", "-f", str(path)], check=True)
    for old, new in MOVED.items():
        page = ROOT / "public-docs" / old / "index.html"
        page.parent.mkdir()
        page.write_text(
            f'<!doctype html><meta charset="utf-8"><title>Legio · Documentation</title>'
            f'<link rel="canonical" href="https://docs.getlegio.dev/{new}/">'
            f'<meta http-equiv="refresh" content="0; url=../{new}/">'
            f'<a href="../{new}/">Cette page a changé d’adresse.</a>\n',
            encoding="utf-8",
        )


if __name__ == "__main__":
    build()
