"""Cloudflare Pages • Legio

Build from repository root with Python 3.11 or 3.12:
    python -m pip install mkdocs-material==9.6.14 && python build_public_docs.py
Output directory: public-docs
Production branch: main. Attach docs.getlegio.dev in Pages before adding its CNAME.
The site holds only the pages listed below, named by their path under docs/. A guide keeps
its file name as address, an example is served under examples/ and a reference page under
reference/. The site is in French: a page that has a French translation next to it (<name>.fr.md)
is published from that file, under <name>. The images a page shows are copied from docs/images. A link to a
file the site does not hold, a module README for instance, leads to that file on GitHub.
"""

import json
import posixpath
import re
import shutil
import subprocess
import sys
from markdown.extensions.toc import slugify
from pathlib import Path
from tempfile import TemporaryDirectory

ROOT = Path(__file__).resolve().parent
SOURCE = ROOT / "docs"
REPOSITORY = "https://github.com/fg1nc/legio"
SECTIONS = {
    "Découvrir Legio": {
        "Premier cluster": "guides/getting-started.md",
        "Map · Première commande": "guides/getting-started-map.md",
        "Compute · Calculer π": "guides/getting-started-compute.md",
        "Modules": "guides/modules.md",
        "Données": "guides/data.md",
        "Calcul distribué": "guides/compute.md",
        "Workflows": "guides/workflows.md",
        "Workflows en YAML": "guides/workflow-files.md"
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
        "Passer à la 0.11.0": "guides/upgrade.md",
        "Simuler un retrait": "guides/maintenance-simulation.md",
        "Redémarrage un par un": "guides/rolling-restart.md",
        "Diagnostic": "guides/operations.md",
        "Interventions passées": "guides/audit.md"
    },
    "Superviser": {
        "Métriques": "guides/metrics-grafana.md",
        "Journaux": "guides/logs-grafana.md",
        "Traces": "guides/traces-grafana.md"
    },
    "Observatory": {
        "Diagnostiquer un membre": "guides/doctor.md",
        "Retrouver un incident": "guides/incidents.md",
        "Retrouver un calcul": "guides/compute-history.md",
        "Comparer les maps": "guides/map-explorer.md",
        "Ressources d’une JVM": "guides/observatory-jvm.md",
        "Partition très sollicitée": "guides/observatory-partitions.md",
        "Liaison TCP": "guides/observatory-network.md",
        "Clés et flux TCP": "guides/observatory-flux.md",
        "Consensus et verrous": "guides/observatory-cp.md",
        "Lectures et écritures": "guides/observatory-http.md",
        "Ajouter une vue": "guides/observatory-views.md"
    },
    "Référence": {
        "Configuration": "reference/configuration.md",
        "Maps": "reference/maps.md",
        "Collections et services": "reference/services.md",
        "MultiMap": "reference/multimap.md",
        "RingBuffer": "reference/ring-buffer.md",
        "List": "reference/list.md",
        "Objets distribués": "reference/objects.md",
        "Sérialiseurs": "reference/serialization.md",
        "Sécurité et chiffrement": "reference/security.md",
        "Cluster": "reference/cluster.md",
        "Métriques, traces et console web": "reference/observability.md",
        "Calcul": "reference/compute.md",
        "Datasets": "reference/datasets.md",
        "Streaming": "reference/streaming.md",
        "Fichiers": "reference/files.md",
        "Capacités des membres": "reference/member-capabilities.md",
        "Windows": "reference/windows.md"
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
[Passer de la 0.10.0 à la 0.11.0](upgrade.md){ .md-button }

## Legio 0.11.0

La 0.11.0 ajoute le pilote JDBC, les [workflows en YAML](workflow-files.md) et la reprise des flux depuis un point de sauvegarde.
Consultez les [notes de version](https://github.com/fg1nc/legio/blob/main/docs/CHANGELOG.fr.md).

**Vous utilisez la 0.10.0 ?** Prévoyez un arrêt complet du cluster. Les deux versions ne peuvent pas fonctionner ensemble.
Le [guide de migration](upgrade.md) détaille les sauvegardes, les réglages HTTP et la vérification des données au redémarrage.

## Choisir un guide

- **Essayer Java sans Docker** — [Partager une map](getting-started-map.md) ou [estimer π par Monte-Carlo](getting-started-compute.md) sur deux membres.
- **Développer une application** — [Partager des données](data.md) puis [distribuer un calcul](compute.md).
- **Déployer un cluster** — [Définir les nœuds de confiance](trusted-nodes.md) puis [installer Legio sur Kubernetes](kubernetes.md).
- **Préparer une reprise** — [Sauvegarder et restaurer les données](persistence.md) et [diagnostiquer un incident](operations.md).
- **Surveiller un cluster** — [Diagnostiquer un membre](doctor.md) et [retrouver un incident](incidents.md) dans la console web, Observatory.
- **Vérifier un réglage ou une garantie** — La référence, par exemple la [configuration](reference/configuration.md) ou les [maps](reference/maps.md).
- **Voir Legio à l’œuvre** — [Lancer une démo par fonction](examples/demos.md) ou [appeler un serveur en HTTP depuis six langages](examples/http-clients.md).

[Site de Legio](https://getlegio.dev/fr/) · [Code source ↗](https://github.com/fg1nc/legio)
"""


def public_links(body, source, images):
    """Rewrites the links of the page read from `source` (a path under docs/) for the site.

    The images the page shows are added to `images`, as paths under docs/.
    """
    here = posixpath.dirname(PAGES[source])

    def anchor_of(github):
        # GitHub keeps a dash for each space around a dropped character, the site does not.
        return slugify(github, "-").strip("-")

    def public_link(match):
        image, label, target = match.groups()
        if image:
            path = posixpath.normpath(posixpath.join(posixpath.dirname(source), target))
            if not path.startswith("images/"):
                raise ValueError(f"{source}: {target}")
            images.add(path)
            return f"![{label}]({posixpath.relpath(path, here or '.')})"
        if target.startswith("#"):
            return f"[{label}](#{anchor_of(target[1:])})"
        if target.startswith(("https:", "http:", "mailto:")):
            return match.group()
        path, _, anchor = target.partition("#")
        path = posixpath.normpath(posixpath.join(posixpath.dirname(source), path))
        file = posixpath.normpath(posixpath.join("docs", path))
        if path.endswith(".fr.md"):
            path = path.removesuffix(".fr.md") + ".md"
        page = PAGES.get(path)
        if path == "README.md":
            return f"[{label}]({posixpath.relpath('index.md', here or '.')})"
        if page:
            page = posixpath.relpath(page, here or ".")
            return f"[{label}]({page}#{anchor_of(anchor)})" if anchor else f"[{label}]({page})"
        # A file of the repository that the site does not hold is read on GitHub.
        if file.startswith("../") or not (ROOT / file).exists():
            return label
        kind = "tree" if (ROOT / file).is_dir() else "blob"
        return f"[{label}]({REPOSITORY}/{kind}/main/{file}{'#' + anchor if anchor else ''})"

    # The text of a link may run over two lines.
    return re.sub(r"(!?)\[([^\]\n]+(?:\n[^\]\n]+)?)\]\(([^)\n]+)\)", public_link, body)


def build():
    with TemporaryDirectory() as temp:
        docs = Path(temp) / "docs"
        docs.mkdir()
        home = INTRO
        images = set()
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
                (docs / page).write_text(public_links(body, source, images), encoding="utf-8")
                home += f"- [{title}]({page})\n"
        (docs / "index.md").write_text(home, encoding="utf-8")
        (docs / "images").mkdir()
        # The mark of Legio: in white for the header, in blue for the browser tab.
        for image in images | {"images/legio-mark-white.svg", "images/legio-mark.svg"}:
            shutil.copyfile(SOURCE / image, docs / image)
        config = {
            "site_name": "Legio · Documentation",
            "site_url": "https://docs.getlegio.dev/",
            "site_dir": str(ROOT / "public-docs"),
            "nav": nav,
            "validation": {"links": {"anchors": "warn"}},
            "theme": {
                "name": "material", "language": "fr", "font": False,
                "logo": "images/legio-mark-white.svg", "favicon": "images/legio-mark.svg",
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
