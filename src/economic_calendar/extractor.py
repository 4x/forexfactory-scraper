"""Browser-page actions and validation for Forex Factory calendar data."""

from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Any, Protocol

PAGE_READY_TIMEOUT_MS = 10_000
DETAIL_READY_TIMEOUT_MS = 5_000
DOM_POLL_INTERVAL_MS = 100


class Page(Protocol):
    """Minimal browser page interface used by the deterministic extractor."""

    async def evaluate(
        self,
        expression: str,
        await_promise: bool = False,
        return_by_value: bool = False,
    ) -> Any:
        """Evaluate JavaScript in the current page."""


class CalendarExtractionError(RuntimeError):
    """Raised when a calendar page does not yield a valid structured payload."""


@dataclass(frozen=True, slots=True)
class ExtractedCalendarRow:
    """Validated calendar row returned by the page extraction action."""

    event_id: str
    time: str
    currency: str
    impact: str
    event: str
    actual: str
    forecast: str
    previous: str
    has_detail: bool


@dataclass(frozen=True, slots=True)
class ExtractedCalendarPage:
    """Validated calendar page data and its browser timezone."""

    time_zone: str
    rows: tuple[ExtractedCalendarRow, ...]


def _calendar_action() -> str:
    """Return the self-contained page action that extracts all calendar rows."""
    return rf"""
(async () => {{
  const deadline = Date.now() + {PAGE_READY_TIMEOUT_MS};
  const pollInterval = {DOM_POLL_INTERVAL_MS};
  const text = (root, selector) =>
    (root.querySelector(selector)?.innerText || '').replace(/\s+/g, ' ').trim();

  while (Date.now() < deadline) {{
    const allRows = Array.from(document.querySelectorAll('tr.calendar__row'));
    if (allRows.length > 0) {{
      const rows = allRows
        .filter(row => !row.classList.contains('calendar__row--day-breaker'))
        .filter(row => !row.classList.contains('calendar__row--no-event'))
        .map(row => ({{
          eventId: row.dataset.eventId || '',
          time: text(row, 'td.calendar__time'),
          currency: text(row, 'td.calendar__currency'),
          impact:
            row.querySelector('td.calendar__impact span[title]')?.getAttribute('title') ||
            text(row, 'td.calendar__impact'),
          event: text(row, '.calendar__event-title') || text(row, 'td.calendar__event'),
          actual: text(row, 'td.calendar__actual'),
          forecast: text(row, 'td.calendar__forecast'),
          previous: text(row, 'td.calendar__previous'),
          hasDetail: Boolean(
            row.querySelector('td.calendar__detail a[title="Open Detail"]')
          )
        }}))
        .filter(row => row.event);

      return JSON.stringify({{
        timeZone: Intl.DateTimeFormat().resolvedOptions().timeZone || 'UTC',
        rows
      }});
    }}
    await new Promise(resolve => setTimeout(resolve, pollInterval));
  }}

  return JSON.stringify({{
    error: 'Timed out waiting for Forex Factory calendar rows',
    timeZone: Intl.DateTimeFormat().resolvedOptions().timeZone || 'UTC',
    rows: []
  }});
}})()
"""


def _open_detail_action(event_id: str) -> str:
    """Return a page action that opens one event detail table."""
    encoded_event_id = json.dumps(event_id)
    return rf"""
(() => {{
  const eventId = {encoded_event_id};
  const rows = Array.from(document.querySelectorAll('tr.calendar__row[data-event-id]'));
  const row = rows.find(candidate => candidate.dataset.eventId === eventId);
  const link = row?.querySelector('td.calendar__detail a[title="Open Detail"]');

  if (!row || !link) {{
    return JSON.stringify({{ error: `Detail link not found for event ${{eventId}}` }});
  }}

  link.scrollIntoView({{ block: 'center' }});
  link.click();
  return JSON.stringify({{ opened: true }});
}})()
"""


def _read_detail_action() -> str:
    """Return a page action that waits for, reads, and closes an open detail."""
    return rf"""
(async () => {{
  const deadline = Date.now() + {DETAIL_READY_TIMEOUT_MS};
  const pollInterval = {DOM_POLL_INTERVAL_MS};

  while (Date.now() < deadline) {{
    const detailRow = document.querySelector('tr.calendar__details--detail');
    const specRows = detailRow
      ? Array.from(detailRow.querySelectorAll('table.calendarspecs tr')).filter(
          specRow => specRow.querySelectorAll('td').length >= 2
        )
      : [];
    if (specRows.length > 0) {{
      const detail = {{}};
      specRows.forEach(specRow => {{
        const cells = specRow.querySelectorAll('td');
        const key = (cells[0]?.innerText || '').trim();
        const value = (cells[1]?.innerText || '').trim();
        if (key) detail[key] = value;
      }});
      document.querySelector('a[title="Close Detail"]')?.click();
      return JSON.stringify({{ detail }});
    }}
    await new Promise(resolve => setTimeout(resolve, pollInterval));
  }}

  document.querySelector('a[title="Close Detail"]')?.click();
  return JSON.stringify({{ error: 'Timed out waiting for event detail' }});
}})()
"""


async def extract_calendar_page(page: Page) -> ExtractedCalendarPage:
    """Execute one maintained DOM action and validate its calendar payload."""
    result = await page.evaluate(_calendar_action(), await_promise=True)
    payload = _decode_json_result(result, context="calendar")

    error = payload.get("error")
    if error:
        raise CalendarExtractionError(str(error))

    time_zone = _required_string(payload, "timeZone", context="calendar")
    raw_rows = payload.get("rows")
    if not isinstance(raw_rows, list):
        raise CalendarExtractionError("Calendar payload field 'rows' is not a list")

    rows = tuple(_validate_row(raw_row, index) for index, raw_row in enumerate(raw_rows))
    return ExtractedCalendarPage(time_zone=time_zone, rows=rows)


async def extract_event_detail(page: Page, event_id: str) -> dict[str, str]:
    """Execute the detail DOM action and return a validated specification mapping."""
    if not event_id.isdigit():
        raise CalendarExtractionError(f"Invalid Forex Factory event id: {event_id!r}")

    open_result = await page.evaluate(_open_detail_action(event_id))
    open_payload = _decode_json_result(open_result, context=f"detail open {event_id}")
    open_error = open_payload.get("error")
    if open_error:
        raise CalendarExtractionError(str(open_error))
    if open_payload.get("opened") is not True:
        raise CalendarExtractionError(f"Detail action did not open event {event_id}")

    result = await page.evaluate(_read_detail_action(), await_promise=True)
    payload = _decode_json_result(result, context=f"detail {event_id}")
    error = payload.get("error")
    if error:
        raise CalendarExtractionError(str(error))

    raw_detail = payload.get("detail")
    if not isinstance(raw_detail, dict):
        raise CalendarExtractionError(f"Detail payload for event {event_id} is not an object")

    detail: dict[str, str] = {}
    for key, value in raw_detail.items():
        if not isinstance(key, str) or not isinstance(value, str):
            raise CalendarExtractionError(
                f"Detail payload for event {event_id} contains a non-string entry"
            )
        detail[key] = value
    return detail


def _decode_json_result(result: Any, *, context: str) -> dict[str, Any]:
    """Decode a JSON text result returned by nodriver."""
    if not isinstance(result, str):
        raise CalendarExtractionError(
            f"Expected {context} extraction to return JSON text, got {type(result).__name__}"
        )
    try:
        payload = json.loads(result)
    except json.JSONDecodeError as exc:
        raise CalendarExtractionError(f"Invalid JSON returned by {context} extraction") from exc
    if not isinstance(payload, dict):
        raise CalendarExtractionError(f"Expected {context} extraction to return an object")
    return payload


def _validate_row(raw_row: Any, index: int) -> ExtractedCalendarRow:
    """Validate one calendar row from an untrusted page payload."""
    context = f"calendar row {index}"
    if not isinstance(raw_row, dict):
        raise CalendarExtractionError(f"{context} is not an object")
    has_detail = raw_row.get("hasDetail")
    if not isinstance(has_detail, bool):
        raise CalendarExtractionError(f"{context} field 'hasDetail' is not a boolean")
    return ExtractedCalendarRow(
        event_id=_required_string(raw_row, "eventId", context=context),
        time=_required_string(raw_row, "time", context=context),
        currency=_required_string(raw_row, "currency", context=context),
        impact=_required_string(raw_row, "impact", context=context),
        event=_required_string(raw_row, "event", context=context),
        actual=_required_string(raw_row, "actual", context=context),
        forecast=_required_string(raw_row, "forecast", context=context),
        previous=_required_string(raw_row, "previous", context=context),
        has_detail=has_detail,
    )


def _required_string(payload: dict[str, Any], key: str, *, context: str) -> str:
    """Return one required string field from a page payload."""
    value = payload.get(key)
    if not isinstance(value, str):
        raise CalendarExtractionError(f"{context} field {key!r} is not a string")
    return value
