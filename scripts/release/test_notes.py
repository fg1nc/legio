import unittest

from notes import from_root, section

TEXT = "# Journal\n\n## 1.1.0-RC1\n\nEssai.\n\n## 1.1.0\n\n### Flux\n\nNotes.\n\n## 1.0.0\n"


class NotesTest(unittest.TestCase):
    def test_the_section_of_one_version(self):
        self.assertEqual("### Flux\n\nNotes.", section(TEXT, "1.1.0"))
        self.assertEqual("Essai.", section(TEXT, "1.1.0-RC1"))
        self.assertEqual(["", ""], [section(TEXT, "1.0.0"), section(TEXT, "1.1")])
        self.assertEqual("Notes.", section("## 1.1.0\r\n\r\nNotes.\r\n", "1.1.0"))

    def test_links_are_read_from_the_root(self):
        for link, expected in (("guides/upgrade.fr.md", "docs/guides/upgrade.fr.md"),
                               ("../legio-sql/README.fr.md#sources", "legio-sql/README.fr.md#sources"),
                               ("#0100", "docs/CHANGELOG.fr.md#0100"),
                               ("https://example.org/a", "https://example.org/a")):
            with self.subTest(link=link):
                self.assertEqual(f"Voir [a\nb]({expected}).", from_root(f"Voir [a\nb]({link})."))


if __name__ == "__main__":
    unittest.main()
