"""Economic calendar domain models and value parsing."""

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import datetime, tzinfo
from enum import Enum

from forex_domain import Currency

TENTATIVE_HOUR = 23
TENTATIVE_MINUTE = 59
TENTATIVE_SECOND = 59


class Impact(Enum):
    """Normalized Forex Factory event impact."""

    LOW = 1
    MEDIUM = 2
    HIGH = 3
    HOLIDAY = 4
    UNKNOWN = 5


@dataclass(frozen=True, slots=True)
class CalendarEvent:
    """Represent one normalized Forex Factory economic calendar event."""

    time: datetime
    currency: Currency
    impact: Impact
    event: str
    actual: str | None = None
    forecast: str | None = None
    previous: str | None = None
    detail: str | None = None


def normalize_impact(text: str) -> Impact:
    """Convert Forex Factory impact text to an :class:`Impact` value."""
    normalized = (text or "").lower()
    if "high" in normalized:
        return Impact.HIGH
    if "medium" in normalized:
        return Impact.MEDIUM
    if "low" in normalized:
        return Impact.LOW
    if "non-economic" in normalized or "holiday" in normalized:
        return Impact.HOLIDAY
    return Impact.UNKNOWN


def parse_time_to_datetime(
    time_text: str,
    base_date: datetime,
    time_zone: tzinfo | None = None,
) -> datetime:
    """Parse a Forex Factory time label on ``base_date``.

    Blank labels must be resolved by the caller because they inherit the previous
    row's time. All-day events sort at midnight and tentative/day-number events
    sort at the end of the day.
    """
    normalized = time_text.strip().lower()
    event_time = base_date.replace(microsecond=0)

    if normalized == "all day":
        event_time = event_time.replace(hour=0, minute=0, second=0)
    elif "tentative" in normalized or "day" in normalized:
        event_time = event_time.replace(
            hour=TENTATIVE_HOUR,
            minute=TENTATIVE_MINUTE,
            second=TENTATIVE_SECOND,
        )
    else:
        match = re.search(r"(\d{1,2}):(\d{2})\s*(am|pm)?", normalized)
        if not match:
            event_time = event_time.replace(hour=0, minute=0, second=0)
        else:
            hour = int(match.group(1))
            minute = int(match.group(2))
            meridiem = match.group(3)
            if minute > 59 or hour > (12 if meridiem else 23):
                raise ValueError(f"Invalid calendar time: {time_text!r}")
            if meridiem == "pm" and hour < 12:
                hour += 12
            elif meridiem == "am" and hour == 12:
                hour = 0
            event_time = event_time.replace(hour=hour, minute=minute, second=0)

    if time_zone is not None:
        event_time = event_time.replace(tzinfo=time_zone)
    return event_time
