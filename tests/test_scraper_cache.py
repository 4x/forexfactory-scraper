"""Tests for calendar persistence and freshness behavior."""

from __future__ import annotations

from datetime import datetime, timedelta
from pathlib import Path

import pandas as pd
import pytest

from economic_calendar import scraper
from economic_calendar.utils.csv_util import CSV_COLUMNS, write_data_to_csv


def _calendar_data(*timestamps: str) -> pd.DataFrame:
    """Build persisted calendar rows for cache tests."""
    rows = [
        {
            "DateTime": timestamp,
            "Currency": "USD",
            "Impact": "HIGH",
            "Event": f"Event {index}",
            "Actual": "",
            "Forecast": "",
            "Previous": "",
            "Detail": "",
        }
        for index, timestamp in enumerate(timestamps)
    ]
    return pd.DataFrame(rows, columns=CSV_COLUMNS)


@pytest.mark.asyncio
async def test_scrape_range_returns_fresh_cache_without_starting_browser(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Reuse fresh persisted rows and restrict them to the requested dates."""
    cache_path = tmp_path / "calendar.csv"
    write_data_to_csv(
        _calendar_data(
            "2026-07-05T23:00:00-10:00",
            "2026-07-06T08:00:00-10:00",
            "2026-07-07T08:00:00-10:00",
        ),
        cache_path,
    )

    async def unexpected_browser_start() -> None:
        """Fail if a fresh cache does not short-circuit browser startup."""
        raise AssertionError("browser should not start")

    monkeypatch.setattr(scraper.uc, "start", unexpected_browser_start)

    result = await scraper.scrape_range_pandas(
        datetime(2026, 7, 6),
        datetime(2026, 7, 6),
        output_csv=cache_path,
    )

    assert result["Event"].tolist() == ["Event 1"]


def test_scrape_range_rejects_negative_freshness() -> None:
    """Reject nonsensical freshness windows before browser work begins."""
    with pytest.raises(ValueError, match="must not be negative"):
        scraper._validate_required_freshness(timedelta(seconds=-1))
