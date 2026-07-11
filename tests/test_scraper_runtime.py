"""Tests for economic-calendar scraper runtime paths and URLs."""

from datetime import datetime
from pathlib import Path

from economic_calendar.scraper import build_calendar_url, save_debug_snapshot


def test_build_calendar_url_uses_forex_factory() -> None:
    """Build daily calendar URLs against the supported Forex Factory host."""
    target_date = datetime(2026, 6, 20)

    assert (
        build_calendar_url(target_date)
        == "https://www.forexfactory.com/calendar?day=jun20.2026"
    )


def test_save_debug_snapshot_uses_runtime_data_directory(
    tmp_path: Path,
    monkeypatch,
) -> None:
    """Write scraper diagnostics below the configured runtime data directory."""
    debug_dir = tmp_path / "calendar-debug"
    monkeypatch.setenv("ECONOMIC_CALENDAR_DEBUG_DIR", str(debug_dir))

    snapshot_path = save_debug_snapshot(
        "<html>diagnostic</html>",
        datetime(2026, 6, 20),
    )

    assert snapshot_path == debug_dir / "economic_calendar_debug_20260620.html"
    assert snapshot_path.read_text(encoding="utf-8") == "<html>diagnostic</html>"
