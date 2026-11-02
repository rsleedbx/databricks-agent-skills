#!/usr/bin/env python3
"""Offline checks for the databricks-lakeflow-connect-saas connector catalog.

`sources.py build` checks the notes targets too, but only with network access. These tests catch a renamed
reference heading, a catalog row that no longer matches NOTES or CATEGORIES, and a SKILL.md description that
groups a connector under a category `list --category` doesn't put it in. Stdlib-only; run with:
  python3 -m unittest discover -s tests -p "*_test.py"
"""
import importlib.util
import re
import unittest
from pathlib import Path

_SKILL = Path(__file__).resolve().parent.parent / "skills" / "databricks-lakeflow-connect-saas"
_spec = importlib.util.spec_from_file_location("sources", _SKILL / "scripts" / "sources.py")
assert _spec is not None
assert _spec.loader is not None
sources = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(sources)


class SaasSourcesTest(unittest.TestCase):
    def setUp(self):
        self.rows = {r["key"]: r for r in sources.load()}

    def test_notes_targets_exist(self):
        missing = sorted({t for t in sources.NOTES.values() if not sources.note_exists(t)})
        self.assertEqual(missing, [], "notes file or heading missing")

    def test_catalog_matches_tables(self):
        # sources.json is written by build from NOTES and CATEGORIES; an edit to either needs a rebuild.
        for k, r in self.rows.items():
            self.assertEqual(r["notes"], sources.NOTES.get(k), k)
            self.assertEqual(r["line_of_business"], sources.category_of(k)["line_of_business"], k)
        for k in set(sources.NOTES) | set(" ".join(sources.CATEGORIES.values()).split()):
            self.assertIn(k, self.rows, f"{k} is in NOTES or CATEGORIES but not in the catalog")

    def test_pages_are_listed(self):
        for k, r in self.rows.items():
            self.assertTrue(r["pages"], k)
            self.assertTrue(all(p == k or p.startswith(k + "-") for p in r["pages"]), k)

    def test_description_categories(self):
        text = (_SKILL / "SKILL.md").read_text()
        desc = re.search(r'^description: "(.*)"$', text, re.MULTILINE).group(1)
        lobs = {r["line_of_business"] for r in self.rows.values()} - {"Other"}
        for lob, names in re.findall(r"(\w[\w ]*?) \(([^)]*)\)", desc):
            if lob not in lobs:
                continue
            for name in names.split(", "):
                hits = sources.find(name)
                self.assertTrue(hits, f"{name!r} in the description matches no connector")
                self.assertIn(lob, {h["line_of_business"] for h in hits}, f"description puts {name!r} under {lob}")


if __name__ == "__main__":
    unittest.main()
