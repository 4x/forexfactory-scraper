"""Tests for calendar persistence and freshness behavior."""

from __future__ import annotations

import asyncio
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


def test_calendar_cache_path_uses_shared_market_data_directory(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Place the package-owned cache below global MARKET_DATA_DIR."""
    monkeypatch.delenv("ECONOMIC_CALENDAR_CACHE_PATH", raising=False)
    monkeypatch.setenv("MARKET_DATA_DIR", str(tmp_path))

    assert scraper.calendar_cache_path() == (tmp_path / "economic-calendar" / "calendar.csv")


def test_calendar_cache_path_allows_package_override(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Prefer the package-specific complete cache path when configured."""
    cache_path = tmp_path / "custom-calendar.csv"
    monkeypatch.setenv("ECONOMIC_CALENDAR_CACHE_PATH", str(cache_path))
    monkeypatch.setenv("MARKET_DATA_DIR", str(tmp_path / "shared"))

    assert scraper.calendar_cache_path() == cache_path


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


@pytest.mark.asyncio
async def test_concurrent_stale_cache_refresh_starts_one_browser(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Serialize refreshers and let waiters consume the first process's cache."""
    cache_path = tmp_path / "calendar.csv"
    scrape_started = asyncio.Event()
    allow_scrape_to_finish = asyncio.Event()
    browser_start_count = 0

    class FakeBrowser:
        """Provide the browser lifecycle used before the patched day scrape."""

        async def get(self, _url: str) -> object:
            """Return an unused fake page."""
            return object()

        def stop(self) -> None:
            """Accept deterministic browser cleanup."""

    async def fake_browser_start() -> FakeBrowser:
        """Count browser launches across both concurrent callers."""
        nonlocal browser_start_count
        browser_start_count += 1
        return FakeBrowser()

    async def gated_day_scrape(*_: object, **__: object) -> list[object]:
        """Hold the refresh lock until the second caller has started waiting."""
        scrape_started.set()
        await allow_scrape_to_finish.wait()
        return []

    monkeypatch.setattr(scraper.uc, "start", fake_browser_start)
    monkeypatch.setattr(scraper, "scrape_day", gated_day_scrape)

    first = asyncio.create_task(
        scraper.scrape_range_pandas(
            datetime(2026, 7, 6),
            datetime(2026, 7, 6),
            output_csv=cache_path,
        )
    )
    await scrape_started.wait()
    second = asyncio.create_task(
        scraper.scrape_range_pandas(
            datetime(2026, 7, 6),
            datetime(2026, 7, 6),
            output_csv=cache_path,
        )
    )
    await asyncio.sleep(scraper.CALENDAR_REFRESH_LOCK_POLL_SECONDS * 2)

    assert browser_start_count == 1

    allow_scrape_to_finish.set()
    first_result, second_result = await asyncio.gather(first, second)

    assert first_result.empty
    assert second_result.empty
    assert browser_start_count == 1


def test_scrape_range_rejects_negative_freshness() -> None:
    """Reject nonsensical freshness windows before browser work begins."""
    with pytest.raises(ValueError, match="must not be negative"):
        scraper._validate_required_freshness(timedelta(seconds=-1))
