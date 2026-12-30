import os
from pathlib import Path
import subprocess
import tempfile
import unittest

from docs_links import check, pair_differences, slug


class DocsLinksTest(unittest.TestCase):
    def setUp(self):
        self.old = Path.cwd()
        self.directory = tempfile.TemporaryDirectory()
        self.root = Path(self.directory.name).resolve()
        os.chdir(self.root)
        subprocess.check_call(["git", "init", "-q"])

    def tearDown(self):
        os.chdir(self.old)
        self.directory.cleanup()

    def write(self, **files):
        for name, text in files.items():
            path = self.root / name.replace("__", "/").replace("_fr_md", ".fr.md").replace("_md", ".md")
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(text, encoding="utf-8")
        subprocess.check_call(["git", "add", "."])

    def problems(self):
        return check(self.root)[1]

    def test_anchor_of_a_heading(self):
        self.assertEqual("synthèse-sql-dun-fichier-parquet", slug("Synthèse SQL d’un fichier `Parquet`"))
        self.assertEqual("membre--lite-", slug("Membre « lite »"))

    def test_links_and_anchors(self):
        self.write(README_md="# Legio\n\n[a](docs/a.md) [b](docs/a.md#détail) [c](#legio) [d](https://example.org/x)\n"
                             "[e](docs/a.md#ancre) [f](docs/a.md#détail-1)\n",
                   docs__a_md='# A\n\n## Détail\n\n<a id="ancre"></a>\n\n## Détail\n\n[up](../README.md#legio)\n')
        self.assertEqual([], self.problems())

    def test_missing_file_and_anchor(self):
        self.write(README_md="# Legio\n\n[a](docs/b.md) [b](docs/a.md#absent)\n\n```\n[c](nowhere.md)\n```\n`[d](nowhere.md)`\n",
                   docs__a_md="# A\n")
        self.assertEqual(["README.md : le fichier de « docs/b.md » n’existe pas",
                          "README.md : l’ancre de « docs/a.md#absent » n’existe pas"], self.problems())

    def test_pair_in_step(self):
        english = "# Start\n\n[Français](a.fr.md)\n\n## Run\n\n```sh\nrun hello\n```\n\n| `a` | one |\n\n[next](b.md#run)\n"
        french = "# Démarrer\n\n[English](a.md)\n\n## Lancer\n\n```sh\nrun bonjour\n```\n\n| `a` | un |\n\n[suite](b.fr.md#lancer)\n"
        self.assertEqual([], list(pair_differences(english, french)))

    def test_pair_out_of_step(self):
        english = "# Start\n\n## Run\n\n```sh\nrun\n```\n\n| `a` | one |\n| `b` | two |\n\n[next](b.md)\n"
        french = "# Démarrer\n\n### Lancer\n\n## Suite\n\n| `a` | un |\n\n[suite](c.md)\n"
        self.assertEqual(["titres : 2 et 3, écart à « Run » / « Lancer »",
                          "blocs de code : 1 et 0, ou langages différents",
                          "lignes de tableau : 2 et 1",
                          "premières cellules de tableau : `b`",
                          "liens : b.md, c.md"], list(pair_differences(english, french)))

    def test_french_page_without_english(self):
        self.write(docs__a_fr_md="# A\n", docs__b_md="# B\n", docs__b_fr_md="# B\n\n## Plus\n")
        self.assertEqual(["docs/a.fr.md : la version anglaise a.md manque",
                          "docs/b.md et b.fr.md : titres : 1 et 2, écart à « fin du fichier » / « Plus »"],
                         self.problems())


if __name__ == "__main__":
    unittest.main()
