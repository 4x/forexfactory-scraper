"""Tests for structured page-action extraction and validation."""

from __future__ import annotations

import json
from typing import Any

import pytest

from economic_calendar.extractor import (
    CalendarExtractionError,
    extract_calendar_page,
    extract_event_detail,
)


class FakePage:
    """Return a configured value from browser evaluation calls."""

    def __init__(self, result: Any | list[Any]) -> None:
        """Store the fake evaluation result."""
        self.results = result.copy() if isinstance(result, list) else [result]
        self.calls: list[tuple[str, bool]] = []

    async def evaluate(
        self,
        expression: str,
        await_promise: bool = False,
        return_by_value: bool = False,
    ) -> Any:
        """Record and satisfy one page evaluation."""
        del return_by_value
        self.calls.append((expression, await_promise))
        return self.results.pop(0)


@pytest.mark.asyncio
async def test_extract_calendar_page_returns_validated_rows() -> None:
    """Decode the page action's JSON boundary into typed row data."""
    page = FakePage(
        json.dumps(
            {
                "timeZone": "America/Los_Angeles",
                "rows": [
                    {
                        "eventId": "123",
                        "time": "8:30am",
                        "currency": "USD",
                        "impact": "High Impact Expected",
                        "event": "Employment Change",
                        "actual": "10K",
                        "forecast": "8K",
                        "previous": "5K",
                        "hasDetail": True,
                    }
                ],
            }
        )
    )

    result = await extract_calendar_page(page)

    assert result.time_zone == "America/Los_Angeles"
    assert result.rows[0].event_id == "123"
    assert result.rows[0].event == "Employment Change"
    assert page.calls[0][1] is True


@pytest.mark.asyncio
async def test_extract_calendar_page_surfaces_action_error() -> None:
    """Turn a page-action timeout into a clear extraction exception."""
    page = FakePage(json.dumps({"error": "calendar timed out", "rows": []}))

    with pytest.raises(CalendarExtractionError, match="calendar timed out"):
        await extract_calendar_page(page)


@pytest.mark.asyncio
async def test_extract_calendar_page_rejects_malformed_row() -> None:
    """Reject payloads that no longer match the maintained DOM contract."""
    page = FakePage(json.dumps({"timeZone": "UTC", "rows": [{"event": 12}]}))

    with pytest.raises(CalendarExtractionError, match="hasDetail"):
        await extract_calendar_page(page)


@pytest.mark.asyncio
async def test_extract_event_detail_returns_string_mapping() -> None:
    """Decode a valid event detail action result."""
    page = FakePage(
        [
            json.dumps({"opened": True}),
            json.dumps({"detail": {"Source": "Statistics office"}}),
        ]
    )

    result = await extract_event_detail(page, "123")

    assert result == {"Source": "Statistics office"}
    assert [call[1] for call in page.calls] == [False, True]


@pytest.mark.asyncio
async def test_extract_event_detail_rejects_unsafe_event_id() -> None:
    """Reject a non-numeric id before interpolating it into page JavaScript."""
    page = FakePage(json.dumps({"detail": {}}))

    with pytest.raises(CalendarExtractionError, match="Invalid Forex Factory event id"):
        await extract_event_detail(page, "123'; alert(1)")
    assert page.calls == []
