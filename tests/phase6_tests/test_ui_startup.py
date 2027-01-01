from __future__ import annotations

import unittest
from pathlib import Path


class StartupUiTests(unittest.TestCase):
    def test_ui_does_not_render_unverified_zero_state(self) -> None:
        html = (
            Path(__file__).parents[2] / "phase1" / "static" / "index.html"
        ).read_text(encoding="utf-8")
        self.assertIn('id="stRecords">—', html)
        self.assertIn(
            'id="importsBody"><tr><td colspan="5" class="empty">проверяю хранилище…',
            html,
        )
        self.assertIn("function pollStartup()", html)
        self.assertIn("if (!body || !body.startup_ready)", html)
        self.assertIn('b.status === "starting"', html)
        self.assertIn("state.searchReady", html)
        self.assertIn('if (state.controlReady) $("fileInput").click()', html)

    def test_ui_only_bootstraps_data_after_control_ready(self) -> None:
        html = (
            Path(__file__).parents[2] / "phase1" / "static" / "index.html"
        ).read_text(encoding="utf-8")
        self.assertIn("if (b.startup_ready && !state.bootstrapped)", html)
        self.assertIn(
            "if (!r.ok || !Array.isArray(r.body && r.body.imports))",
            html,
        )
        self.assertIn("state.lifecycleTimer = setTimeout(pollStartup, 700)", html)

    def test_ui_exposes_storage_location_settings_without_replacing_search_controls(self) -> None:
        html = (
            Path(__file__).parents[2] / "phase1" / "static" / "index.html"
        ).read_text(encoding="utf-8")
        self.assertIn('id="settingsBtn"', html)
        self.assertIn('id="settingsBackdrop"', html)
        self.assertIn('id="locationPath"', html)
        self.assertIn('id="locationPick"', html)
        self.assertIn('/api/storage-location/pick', html)
        self.assertIn('/api/storage-location/validate', html)
        self.assertIn('/api/storage-location/operations', html)
        self.assertIn("attach_existing", html)
        self.assertIn("Подключить базу", html)
        self.assertIn("подключена без копирования", html)
        self.assertIn("readiness_error", html)
        self.assertIn("control_error", html)
        self.assertIn('id="searchBtn"', html)
        self.assertIn('id="fileInput"', html)


if __name__ == "__main__":
    unittest.main()
