import os
from pathlib import Path
import subprocess
import tempfile
import unittest

from docs_links import check, list_problems, pair_differences, slug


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

    def test_lists_the_site_shows_as_github_does(self):
        for page in ("- one\n  wrapped\n    - nested\n      wrapped\n        - deeper\n- two\n",
                     "- one\n\n    ```sh\n    run\n\n      twice\n    ```\n\n    More about one.\n\n- two\n",
                     "1. one\n    ```sh\n    - not a list\n    ```\n2. two\n\n    - nested\n    - nested\n\n3. three\n",
                     "Text.\n\n- one\n- two\n\nText - with a dash\nand 2 words.\n"):
            self.assertEqual([], list(list_problems(page)), page)

    def test_lists_the_site_would_show_otherwise(self):
        indent, empty = "indentez de quatre espaces par niveau de liste", "laissez une ligne vide avant cet élément de liste"
        self.assertEqual([(2, indent), (3, indent)], list(list_problems("- one\n  - nested\n  - nested\n- two\n")))
        self.assertEqual([(3, indent), (7, indent)], list(list_problems("1. one\n\n   ```sh\n   run\n   ```\n\n   More.\n")))
        self.assertEqual([(3, indent)], list(list_problems("- one\n    - nested\n      - deeper\n")))
        self.assertEqual([(4, empty)], list(list_problems("- one\n\n    More about one.\n- two\n- three\n")))
        self.assertEqual([(6, empty)], list(list_problems("- one\n\n    ```sh\n    run\n    ```\n- two\n")))
        self.assertEqual([(5, empty)], list(list_problems("- one\n\n    - nested\n    - nested\n- two\n")))
        self.assertEqual([(2, empty)], list(list_problems("Text:\n- one\n- two\n")))

    def test_lists_of_a_pair(self):
        self.write(docs__a_md="# A\n\n- one\n  - nested\n", docs__a_fr_md="# A\n\n- un\n    - imbriqué\n",
                   docs__notes_md="# Notes\n\n- one\n  - nested\n")
        self.assertEqual(["docs/a.md:4 : indentez de quatre espaces par niveau de liste"], self.problems())


if __name__ == "__main__":
    unittest.main()
