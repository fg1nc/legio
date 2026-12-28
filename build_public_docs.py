"""Cloudflare Pages • Legio

Build from repository root with Python 3.11 or 3.12:
    python -m pip install mkdocs-material==9.6.14 && python build_public_docs.py
Output directory: public-docs
Production branch: main. Attach docs.getlegio.dev in Pages before adding its CNAME.
The site holds only the guides listed below.
"""

import json
import re
import subprocess
import sys
from markdown.extensions.toc import slugify
from pathlib import Path
from tempfile import TemporaryDirectory

ROOT = Path(__file__).resolve().parent
SOURCE = ROOT / "docs/guides"
SECTIONS = {
    "Découvrir Legio": {
        "Premier cluster": "demarrage.md",
        "Modules": "modules.md",
        "Données": "donnees.md",
        "Calcul distribué": "calcul.md"
    },
    "Administrer un cluster": {
        "Sauvegarde et restauration": "persistance.md",
        "Nœuds de confiance": "trusted-nodes.md",
        "Kubernetes": "kubernetes.md",
        "Maintenance": "maintenance.md",
        "Diagnostic": "exploitation.md"
    },
    "Superviser": {
        "Métriques": "metriques-grafana.md",
        "Journaux": "logs-grafana.md",
        "Traces": "traces-grafana.md"
    }
}
GUIDES = {page for pages in SECTIONS.values() for page in pages.values()}
INTRO = """# Guide de Legio

Lancez deux processus Java, partagez une valeur entre eux puis exécutez un calcul sur le cluster. Pour le premier exercice, préparez un JDK 25 et une copie du [dépôt Legio](https://github.com/fg1nc/legio).

[Créer mon premier cluster](demarrage.md){ .md-button .md-button--primary }
[Code source ↗](https://github.com/fg1nc/legio){ .md-button }

## Choisir un guide

- **Développer une application** — [Partager des données](donnees.md) puis [distribuer un calcul](calcul.md).
- **Déployer un cluster** — [Définir les nœuds de confiance](trusted-nodes.md) puis [installer Legio sur Kubernetes](kubernetes.md).
- **Préparer une reprise** — [Sauvegarder et restaurer les données](persistance.md) et [diagnostiquer un incident](exploitation.md).

[Site de Legio](https://getlegio.dev/) · [Feuille de route](https://github.com/fg1nc/legio/blob/main/docs/VERSIONS-STABLES.md)
"""


def public_link(match):
    label, target = match.groups()
    if target.startswith("#"):
        return f"[{label}](#{slugify(target[1:], '-')})"
    path = target.split("#")[0]
    if path in GUIDES or target.startswith(("https:", "http:", "mailto:")):
        return match.group()
    # Keep references to unpublished repository files as plain text.
    return label


def build():
    with TemporaryDirectory() as temp:
        docs = Path(temp) / "docs"
        docs.mkdir()
        home = INTRO
        nav = [{"Accueil": "index.md"}]
        for section, pages in SECTIONS.items():
            nav.append({section: [{title: page} for title, page in pages.items()]})
            home += f"\n## {section}\n\n"
            for title, page in pages.items():
                source = SOURCE / page
                if source.is_symlink() or source.resolve().parent != SOURCE.resolve():
                    raise ValueError(page)
                body = source.read_text(encoding="utf-8")
                body = re.sub(r"^\[Guide de Legio\].*?\n\n", "", body)
                body = re.sub(r"\[([^\]\n]+)\]\(([^)\n]+)\)", public_link, body)
                (docs / page).write_text(body, encoding="utf-8")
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


if __name__ == "__main__":
    build()
