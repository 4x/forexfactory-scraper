"""Deterministic Forex Factory calendar scraping orchestration."""

from __future__ import annotations

import asyncio
import errno
import logging
import os
import re
import time
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from os import PathLike
from pathlib import Path
from typing import Any, BinaryIO, Protocol
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import nodriver as uc
import pandas as pd
from forex_domain import Currency

from .event import CalendarEvent, Impact, normalize_impact, parse_time_to_datetime
from .extractor import (
    ExtractedCalendarPage,
    Page,
    extract_calendar_page,
    extract_event_detail,
)
from .utils.csv_util import (
    CSV_COLUMNS,
    empty_calendar_dataframe,
    merge_new_data,
    read_existing_data,
    write_data_to_csv,
)

logger = logging.getLogger(__name__)

FOREX_FACTORY_CALENDAR_URL = "https://www.forexfactory.com/calendar"
DEBUG_DIRECTORY_ENV_VAR = "ECONOMIC_CALENDAR_DEBUG_DIR"
CALENDAR_CACHE_PATH_ENV_VAR = "ECONOMIC_CALENDAR_CACHE_PATH"
MARKET_DATA_DIRECTORY_ENV_VAR = "MARKET_DATA_DIR"
DEFAULT_DEBUG_DIRECTORY = Path("data/economic-calendar/debug")
DEFAULT_CALENDAR_CACHE_FILE = Path("data/economic-calendar/calendar.csv")
DEFAULT_REQUIRED_FRESHNESS = timedelta(hours=24)
CALENDAR_REFRESH_LOCK_TIMEOUT_SECONDS = 180.0
CALENDAR_REFRESH_LOCK_POLL_SECONDS = 0.1
MAX_DEBUG_SNAPSHOT_CHARACTERS = 300_000
SCRAPE_ATTEMPTS = 2
RETRY_DELAY_SECONDS = 0.5
UNKNOWN_CURRENCY_SYMBOL = "XXX"


class NavigablePage(Page, Protocol):
    """Browser page operations required by the scraper."""

    async def get(self, url: str) -> Any:
        """Navigate to ``url``."""


class CalendarScrapeError(RuntimeError):
    """Raised when a requested calendar scrape cannot be completed safely."""


@dataclass(frozen=True, slots=True)
class _PageEvent:
    """Associate one domain event with its source-page detail metadata."""

    event_id: str
    has_detail: bool
    event: CalendarEvent


def build_calendar_url(the_date: datetime) -> str:
    """Build the Forex Factory daily calendar URL for a date."""
    date_string = the_date.strftime("%b%d.%Y").lower()
    return f"{FOREX_FACTORY_CALENDAR_URL}?day={date_string}"


def save_debug_snapshot(page_html: str, the_date: datetime) -> Path:
    """Save a truncated scraper diagnostic below the runtime data directory."""
    debug_directory = Path(
        os.getenv(
            DEBUG_DIRECTORY_ENV_VAR,
            str(_market_data_directory() / "economic-calendar" / "debug"),
        )
    )
    debug_directory.mkdir(parents=True, exist_ok=True)
    snapshot_path = debug_directory / f"economic_calendar_debug_{the_date.strftime('%Y%m%d')}.html"
    snapshot_path.write_text(
        page_html[:MAX_DEBUG_SNAPSHOT_CHARACTERS],
        encoding="utf-8",
    )
    return snapshot_path


def calendar_cache_path() -> Path:
    """Return the package-owned economic-calendar cache path."""
    return Path(
        os.getenv(
            CALENDAR_CACHE_PATH_ENV_VAR,
            str(_market_data_directory() / "economic-calendar" / "calendar.csv"),
        )
    )


def events_to_dataframe(events: list[CalendarEvent]) -> pd.DataFrame:
    """Convert calendar domain objects to the stable public DataFrame schema."""
    if not events:
        return empty_calendar_dataframe()

    rows = [
        {
            "DateTime": event.time.isoformat(),
            "Currency": event.currency,
            "Impact": event.impact.name if event.impact is not Impact.UNKNOWN else "",
            "Event": event.event,
            "Actual": event.actual or "",
            "Forecast": event.forecast or "",
            "Previous": event.previous or "",
            "Detail": event.detail or "",
        }
        for event in events
    ]
    return pd.DataFrame(rows, columns=CSV_COLUMNS)


def calendar_page_to_events(
    calendar_page: ExtractedCalendarPage,
    the_date: datetime,
) -> list[_PageEvent]:
    """Convert validated page rows to timezone-aware domain objects."""
    try:
        time_zone = ZoneInfo(calendar_page.time_zone)
    except ZoneInfoNotFoundError as exc:
        raise CalendarScrapeError(
            f"Browser reported unknown timezone {calendar_page.time_zone!r}"
        ) from exc

    page_events: list[_PageEvent] = []
    inherited_time = ""
    for index, row in enumerate(calendar_page.rows):
        time_label = row.time.strip()
        if time_label:
            inherited_time = time_label
        elif inherited_time:
            time_label = inherited_time
        else:
            raise CalendarScrapeError(
                f"Calendar row {index} ({row.event!r}) has no time to inherit"
            )

        currency_symbol = row.currency.strip() or UNKNOWN_CURRENCY_SYMBOL
        try:
            currency = Currency(symbol=currency_symbol)
        except ValueError as exc:
            raise CalendarScrapeError(
                f"Calendar row {index} has invalid currency {currency_symbol!r}"
            ) from exc

        event_time = parse_time_to_datetime(time_label, the_date, time_zone)
        event = CalendarEvent(
            time=event_time,
            currency=currency,
            impact=normalize_impact(row.impact),
            event=row.event,
            actual=row.actual or None,
            forecast=row.forecast or None,
            previous=row.previous or None,
        )
        page_events.append(
            _PageEvent(
                event_id=row.event_id,
                has_detail=row.has_detail,
                event=event,
            )
        )
    return page_events


async def scrape_range_pandas(
    from_date: datetime,
    to_date: datetime,
    output_csv: str | PathLike[str] | None = None,
    scrape_details: bool = False,
    required_freshness: timedelta = DEFAULT_REQUIRED_FRESHNESS,
) -> pd.DataFrame:
    """Return cached or freshly scraped calendar events for a date range.

    The browser's IANA timezone is applied to each event, including historical
    daylight-saving transitions. Results are always persisted. A cache written
    within ``required_freshness`` is returned without launching a browser;
    otherwise fresh values are merged into it and written once after the full
    range has completed successfully. Pass ``output_csv`` to select a cache
    location, or omit it to use the shared package cache.
    """
    _validate_date_range(from_date, to_date)
    _validate_required_freshness(required_freshness)
    cache_path = Path(output_csv) if output_csv is not None else calendar_cache_path()
    existing_data = read_existing_data(cache_path)
    if _is_fresh_cache(cache_path, required_freshness):
        cached_data = _filter_calendar_range(existing_data, from_date, to_date)
        logger.info(
            "Loaded %d cached calendar events from %s",
            len(cached_data),
            cache_path,
        )
        return cached_data

    refresh_lock = await _acquire_calendar_refresh_lock(cache_path)
    try:
        existing_data = read_existing_data(cache_path)
        if _is_fresh_cache(cache_path, required_freshness):
            cached_data = _filter_calendar_range(existing_data, from_date, to_date)
            logger.info(
                "Loaded %d calendar events refreshed by another process from %s",
                len(cached_data),
                cache_path,
            )
            return cached_data

        browser = None
        all_events: list[CalendarEvent] = []
        try:
            browser = await uc.start()
            page = await browser.get("about:blank")
            for the_date in _calendar_dates(from_date, to_date):
                day_events = await scrape_day(
                    page,
                    the_date,
                    existing_data=existing_data,
                    scrape_details=scrape_details,
                )
                all_events.extend(day_events)
        except CalendarScrapeError:
            raise
        except Exception as exc:
            logger.error("Calendar browser session failed", exc_info=True)
            raise CalendarScrapeError(f"Calendar browser session failed: {exc}") from exc
        finally:
            if browser is not None:
                try:
                    browser.stop()
                    await asyncio.sleep(0)
                except Exception:
                    logger.error("Could not close the calendar browser", exc_info=True)

        scraped_data = events_to_dataframe(all_events)
        merged_data = merge_new_data(existing_data, scraped_data)
        write_data_to_csv(merged_data, cache_path)

        logger.info(
            "Scraped %d calendar events from %s through %s",
            len(all_events),
            from_date.date(),
            to_date.date(),
        )
        return scraped_data
    finally:
        try:
            await asyncio.to_thread(_release_calendar_refresh_lock, refresh_lock)
        except OSError:
            logger.error(
                "Could not release calendar refresh lock for %s",
                cache_path,
                exc_info=True,
            )


async def scrape_day(
    page: NavigablePage,
    the_date: datetime,
    existing_data: pd.DataFrame | None = None,
    scrape_details: bool = False,
) -> list[CalendarEvent]:
    """Scrape and normalize one Forex Factory calendar day."""
    url = build_calendar_url(the_date)
    last_error: Exception | None = None
    page_events: list[_PageEvent] | None = None

    for attempt in range(1, SCRAPE_ATTEMPTS + 1):
        try:
            await page.get(url)
            extracted_page = await extract_calendar_page(page)
            page_events = calendar_page_to_events(extracted_page, the_date)
            break
        except Exception as exc:
            last_error = exc
            logger.warning(
                "Calendar extraction attempt %d/%d failed for %s: %s",
                attempt,
                SCRAPE_ATTEMPTS,
                the_date.date(),
                exc,
            )
            if attempt < SCRAPE_ATTEMPTS:
                await asyncio.sleep(RETRY_DELAY_SECONDS)

    if page_events is None:
        snapshot_path = await _save_failure_snapshot(page, the_date)
        diagnostic = f"; diagnostic saved to {snapshot_path}" if snapshot_path else ""
        raise CalendarScrapeError(
            f"Could not scrape calendar for {the_date.date()}{diagnostic}: {last_error}"
        ) from last_error

    if scrape_details:
        try:
            page_events = await _add_event_details(
                page,
                page_events,
                (existing_data if existing_data is not None else empty_calendar_dataframe()),
            )
        except Exception as exc:
            snapshot_path = await _save_failure_snapshot(page, the_date)
            diagnostic = f"; diagnostic saved to {snapshot_path}" if snapshot_path else ""
            raise CalendarScrapeError(
                f"Could not scrape details for {the_date.date()}{diagnostic}: {exc}"
            ) from exc

    return [page_event.event for page_event in page_events]


async def _add_event_details(
    page: Page,
    page_events: list[_PageEvent],
    existing_data: pd.DataFrame,
) -> list[_PageEvent]:
    """Populate requested event details from cache or the live detail action."""
    detailed_events: list[_PageEvent] = []
    for page_event in page_events:
        cached_detail = _find_cached_detail(existing_data, page_event.event)
        if cached_detail:
            detail = cached_detail
        elif page_event.has_detail:
            detail_data = await extract_event_detail(page, page_event.event_id)
            detail = _detail_data_to_string(detail_data)
        else:
            detail = ""
        detailed_events.append(
            replace(page_event, event=replace(page_event.event, detail=detail or None))
        )
    return detailed_events


def _find_cached_detail(
    existing_data: pd.DataFrame,
    event: CalendarEvent,
) -> str:
    """Return a cached detail string for an event when available."""
    if existing_data.empty:
        return ""
    currency_values = existing_data["Currency"].map(str).str.strip()
    event_values = existing_data["Event"].map(str).str.strip()
    matches = existing_data.loc[
        (existing_data["DateTime"] == event.time.isoformat())
        & (currency_values == event.currency.symbol)
        & (event_values == event.event)
    ]
    if matches.empty:
        return ""
    detail = matches.iloc[0]["Detail"]
    return "" if pd.isna(detail) else str(detail).strip()


def _detail_data_to_string(detail_data: dict[str, str]) -> str:
    """Serialize event detail specifications into the legacy CSV field."""
    parts = []
    for key, value in detail_data.items():
        clean_key = re.sub(r"\s+", " ", key).strip()
        clean_value = re.sub(r"\s+", " ", value).strip()
        parts.append(f"{clean_key}: {clean_value}")
    return " | ".join(parts)


async def _save_failure_snapshot(
    page: Page,
    the_date: datetime,
) -> Path | None:
    """Capture page HTML after a final extraction failure."""
    try:
        page_html = await page.evaluate("document.documentElement.outerHTML")
        if not isinstance(page_html, str) or not page_html:
            logger.error("Browser returned no HTML for failed calendar page")
            return None
        snapshot_path = save_debug_snapshot(page_html, the_date)
        logger.warning("Saved failed calendar page to %s", snapshot_path)
        return snapshot_path
    except Exception:
        logger.error("Could not save failed calendar page HTML", exc_info=True)
        return None


def _validate_date_range(from_date: datetime, to_date: datetime) -> None:
    """Reject inverted calendar ranges before launching a browser."""
    if from_date.date() > to_date.date():
        raise ValueError("from_date must be on or before to_date")


def _market_data_directory() -> Path:
    """Return the shared root for market-data artifacts."""
    return Path(
        os.getenv(
            MARKET_DATA_DIRECTORY_ENV_VAR,
            str(DEFAULT_CALENDAR_CACHE_FILE.parents[1]),
        )
    )


def _validate_required_freshness(required_freshness: timedelta) -> None:
    """Reject freshness windows that cannot represent a usable cache age."""
    if not isinstance(required_freshness, timedelta):
        raise TypeError("required_freshness must be a datetime.timedelta")
    if required_freshness < timedelta(0):
        raise ValueError("required_freshness must not be negative")


async def _acquire_calendar_refresh_lock(cache_path: Path) -> BinaryIO:
    """Acquire the cache-specific interprocess refresh lock without blocking asyncio."""
    lock_path = cache_path.with_name(f".{cache_path.name}.refresh.lock")
    try:
        return await asyncio.to_thread(_acquire_file_lock, lock_path)
    except TimeoutError as exc:
        raise CalendarScrapeError(
            "Timed out waiting for another process to refresh the economic-calendar "
            f"cache at {cache_path}"
        ) from exc


def _acquire_file_lock(lock_path: Path) -> BinaryIO:
    """Open and exclusively lock one byte of a cross-platform lock file."""
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    handle = lock_path.open("a+b")
    handle.seek(0, os.SEEK_END)
    if handle.tell() == 0:
        handle.write(b"\0")
        handle.flush()
    deadline = time.monotonic() + CALENDAR_REFRESH_LOCK_TIMEOUT_SECONDS
    try:
        while True:
            try:
                _lock_file(handle)
                return handle
            except OSError as exc:
                if exc.errno not in {errno.EACCES, errno.EAGAIN, errno.EDEADLK}:
                    raise
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise TimeoutError(
                        f"Timed out acquiring calendar refresh lock {lock_path}"
                    ) from exc
                time.sleep(min(CALENDAR_REFRESH_LOCK_POLL_SECONDS, remaining))
    except BaseException:
        handle.close()
        raise


def _lock_file(handle: BinaryIO) -> None:
    """Acquire a non-blocking operating-system lock for one open lock file."""
    handle.seek(0)
    if os.name == "nt":
        import msvcrt

        msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
        return

    import fcntl

    fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)


def _release_calendar_refresh_lock(handle: BinaryIO) -> None:
    """Release and close one acquired calendar refresh lock handle."""
    try:
        handle.seek(0)
        if os.name == "nt":
            import msvcrt

            msvcrt.locking(handle.fileno(), msvcrt.LK_UNLCK, 1)
        else:
            import fcntl

            fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
    finally:
        handle.close()


def _is_fresh_cache(cache_path: Path, required_freshness: timedelta) -> bool:
    """Return whether a persisted calendar is within the requested age."""
    if not cache_path.is_file():
        return False
    modified_at = datetime.fromtimestamp(cache_path.stat().st_mtime, tz=UTC)
    return datetime.now(UTC) - modified_at <= required_freshness


def _filter_calendar_range(
    data: pd.DataFrame,
    from_date: datetime,
    to_date: datetime,
) -> pd.DataFrame:
    """Select cached events whose local calendar dates are in the requested range."""
    if data.empty:
        return data.copy()
    timestamps = data["DateTime"].map(_parse_cached_datetime)
    invalid_timestamps = timestamps.isna()
    if invalid_timestamps.any():
        invalid_count = int(invalid_timestamps.sum())
        raise CalendarScrapeError(
            f"Persisted calendar contains {invalid_count} invalid DateTime value(s)"
        )
    dates = timestamps.map(lambda value: value.date())
    matches = (dates >= from_date.date()) & (dates <= to_date.date())
    return data.loc[matches, CSV_COLUMNS].reset_index(drop=True)


def _parse_cached_datetime(value: object) -> datetime | None:
    """Parse an ISO cache timestamp without discarding its local date offset."""
    try:
        return datetime.fromisoformat(str(value))
    except ValueError:
        return None


def _calendar_dates(from_date: datetime, to_date: datetime) -> list[datetime]:
    """Return midnight datetime values for each requested calendar date."""
    day_count = (to_date.date() - from_date.date()).days + 1
    first_day = datetime.combine(from_date.date(), datetime.min.time())
    return [first_day + timedelta(days=offset) for offset in range(day_count)]
