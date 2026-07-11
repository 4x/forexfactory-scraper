"""Tests for conversion from extracted rows to calendar domain objects."""

from datetime import datetime

import pytest

from economic_calendar.extractor import ExtractedCalendarPage, ExtractedCalendarRow
from economic_calendar.scraper import CalendarScrapeError, calendar_page_to_events


def _row(**overrides: object) -> ExtractedCalendarRow:
    """Build one extracted row with concise test overrides."""
    values: dict[str, object] = {
        "event_id": "123",
        "time": "8:30am",
        "currency": "USD",
        "impact": "High Impact Expected",
        "event": "Employment Change",
        "actual": "10K",
        "forecast": "8K",
        "previous": "5K",
        "has_detail": True,
    }
    values.update(overrides)
    return ExtractedCalendarRow(**values)  # type: ignore[arg-type]


def test_calendar_page_to_events_applies_historical_dst() -> None:
    """Use the browser IANA zone rather than today's fixed UTC offset."""
    page = ExtractedCalendarPage(
        time_zone="America/Los_Angeles",
        rows=(_row(),),
    )

    summer = calendar_page_to_events(page, datetime(2026, 7, 10))[0].event
    winter = calendar_page_to_events(page, datetime(2026, 11, 10))[0].event

    assert summer.time.isoformat() == "2026-07-10T08:30:00-07:00"
    assert winter.time.isoformat() == "2026-11-10T08:30:00-08:00"


def test_calendar_page_to_events_inherits_blank_row_time() -> None:
    """Assign simultaneous rows the last explicit calendar time."""
    page = ExtractedCalendarPage(
        time_zone="UTC",
        rows=(
            _row(event_id="1", time="5:30am", event="Employment Change"),
            _row(event_id="2", time="", event="Unemployment Rate"),
        ),
    )

    events = calendar_page_to_events(page, datetime(2026, 7, 10))

    assert events[0].event.time == events[1].event.time


def test_calendar_page_to_events_rejects_invalid_currency() -> None:
    """Fail loudly when the page contract yields an invalid currency symbol."""
    page = ExtractedCalendarPage(time_zone="UTC", rows=(_row(currency="US"),))

    with pytest.raises(CalendarScrapeError, match="invalid currency"):
        calendar_page_to_events(page, datetime(2026, 7, 10))
