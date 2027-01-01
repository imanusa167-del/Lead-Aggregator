from __future__ import annotations

import unittest
from pathlib import Path


STATIC = Path(__file__).resolve().parents[2] / "phase1" / "static"


class UiHighlightWiringTests(unittest.TestCase):
    """Static guards: the page must stay wired to the highlight module."""

    def test_page_loads_highlight_module_and_styles_marks(self) -> None:
        page = (STATIC / "index.html").read_text(encoding="utf-8")
        self.assertIn('<script src="/static/highlight.js"></script>', page)
        self.assertIn("mark.hit", page)

    def test_results_are_rendered_through_highlighter(self) -> None:
        page = (STATIC / "index.html").read_text(encoding="utf-8")
        self.assertIn("LAHighlight.queryTerms(state.lastQuery)", page)
        self.assertIn("LAHighlight.highlightHtml", page)

    def test_highlight_module_exposes_pure_functions(self) -> None:
        module = (STATIC / "highlight.js").read_text(encoding="utf-8")
        for name in ("queryTerms", "findRanges", "highlightHtml", "tokenize"):
            self.assertIn(name, module)

    def test_result_meta_shows_the_source_database_name(self) -> None:
        page = (STATIC / "index.html").read_text(encoding="utf-8")
        self.assertIn("badge-base", page)
        self.assertIn("база:", page)
        self.assertIn("esc(it.source_label)", page)


if __name__ == "__main__":
    unittest.main()
