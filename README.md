# Economic Calendar

Deterministically scrape Forex Factory economic calendar events and central-bank rates into pandas DataFrames, with optional CSV persistence.

This is a normal Python package and scheduled-data workflow. It does not contain or require an agent skill.

## Standalone uv setup

The repository owns its virtual environment and `uv.lock`, even though it remains physically nested under `HawaiiFX/packages`.

The expected sibling layout is:

```text
HawaiiFX/
└── packages/
    ├── economic-calendar/
    ├── forex-domain/
    └── hawaiifx-logging/
```

`forex-domain`, `hawaiifx-environment`, and `hawaiifx-logging` are configured as editable relative path sources. From this directory, install the locked environment and verify it with:

```powershell
uv sync
uv run pytest -m "not integration" -q
```

`nodriver` is pinned to commit `0779a83a466d6aaf174c5be57327e9092bc67a21` in the `4x/nodriver` fork. The published 0.50.3 generator used the host's default text encoding and emitted a non-UTF-8 byte in `nodriver/cdp/network.py` on Windows; current Python 3.14 releases correctly reject that source. The pinned commit makes generated CDP text explicitly UTF-8 and repairs the affected generated module. Keep the immutable pin until a later upstream release contains the same fix.

The empty local `[tool.uv.workspace]` table makes this nested repository its own uv project boundary. If the repository is moved away from the sibling layout, update the two paths under `[tool.uv.sources]` in `pyproject.toml`.

## Calendar API

```python
import asyncio
from datetime import datetime

from economic_calendar import scrape_range_pandas


async def main() -> None:
    """Fetch one week of calendar events."""
    data = await scrape_range_pandas(
        from_date=datetime(2026, 7, 6),
        to_date=datetime(2026, 7, 12),
        scrape_details=False,
    )
    print(data.head())


asyncio.run(main())
```

Every call persists its result. By default, all callers share `<MARKET_DATA_DIR>/economic-calendar/calendar.csv`, with `MARKET_DATA_DIR=data` when unset. The package-specific `ECONOMIC_CALENDAR_CACHE_PATH` can override the complete cache path. Pass `output_csv` for a one-call override:

```python
data = await scrape_range_pandas(
    from_date=datetime(2026, 7, 6),
    to_date=datetime(2026, 7, 12),
    output_csv="data/calendar.csv",
)
```

`required_freshness` defaults to 24 hours. When the persisted CSV is younger than that, the requested date range is returned from disk without starting a browser. Supply another `timedelta` to change the window; `timedelta(0)` always requires a new scrape in normal use.

```python
from datetime import timedelta

data = await scrape_range_pandas(
    from_date=datetime(2026, 7, 6),
    to_date=datetime(2026, 7, 12),
    required_freshness=timedelta(hours=6),
)
```

After a scrape succeeds, the CSV cache is merged and atomically replaced. Existing rows receive newly populated impact, actual, forecast, previous, and detail values; a blank fresh value does not erase populated cached data. Whether loaded or freshly scraped, the method returns only events in the requested date range.

Stale-cache refresh is serialized with a cache-specific operating-system file lock. When several application processes request the shared cache at once, one process launches the browser while the others wait and then recheck the refreshed cache. This keeps multi-lane supervisors from starting redundant Chromium sessions and exhausting host memory. A lock-wait timeout raises `CalendarScrapeError`; the lock file itself may remain on disk because ownership is tracked by the operating system rather than by file existence.

Set `scrape_details=True` to open each available event detail and serialize its specification table into the `Detail` field. Cached details are reused when possible. Detail scraping is slower because Forex Factory loads each panel on demand.

## DataFrame schema

| Column | Python representation | Description |
| --- | --- | --- |
| `DateTime` | `str` | ISO-8601 timestamp with the browser timezone's date-correct UTC offset |
| `Currency` | `forex_domain.Currency` | Three-letter currency object |
| `Impact` | `str` | `HIGH`, `MEDIUM`, `LOW`, `HOLIDAY`, or empty when unknown |
| `Event` | `str` | Event name |
| `Actual` | `str` | Released value, when available |
| `Forecast` | `str` | Forecast value, when available |
| `Previous` | `str` | Previous value, when available |
| `Detail` | `str` | Flattened event specification table when details were requested |

Forex Factory displays simultaneous events with a blank time after the first row. Those rows inherit the preceding explicit time. All-day events sort at midnight; tentative and numbered-day events sort at `23:59:59`.

The browser's IANA timezone is captured with the page payload and applied through `zoneinfo`, so historical daylight-saving offsets are correct. The old implementation used today's fixed local offset for every requested date.

## CLI

```powershell
uv run economic-calendar --start 2026-07-06 --end 2026-07-12 --csv data/calendar.csv
uv run economic-calendar --start 2026-07-10 --end 2026-07-10 --details
```

The standalone command loads `packages/economic-calendar/.env` over the HawaiiFX repository environment, subject to exported-process precedence.

## Extraction design

The previous calendar scraper had two incompatible mechanisms:

- an element-handle path that returned dictionaries, although the caller expected `CalendarEvent` objects;
- a JavaScript fallback that constructed the expected domain objects, but ran only after an element-query exception.

The current implementation follows the structured page-action idea described by [browsing-skills](https://github.com/browsing-skills/browsing-skills): after navigation, a maintained JavaScript action runs in the page, reads the DOM once, and returns JSON with a defined shape. Python validates that untrusted payload before creating domain objects. Optional detail panels use small open and read/close page actions because Forex Factory renders a detail panel only after the click action returns.

Selectors and page actions live in `src/economic_calendar/extractor.py`; browser lifecycle, retry behavior, domain conversion, and persistence orchestration live in `src/economic_calendar/scraper.py`. A selector change therefore has one implementation path instead of two partially compatible paths.

## Failures and diagnostics

Malformed payloads, invalid currencies, browser failures, detail failures, and incompatible CSV files raise explicit exceptions instead of silently returning empty data or overwriting a cache.

After a final page extraction failure, a truncated HTML snapshot is stored under `<MARKET_DATA_DIR>/economic-calendar/debug/`. Set `ECONOMIC_CALENDAR_DEBUG_DIR` to select another runtime location.

## Central-bank rates

```python
from economic_calendar import scrape_bank_rates

rates = await scrape_bank_rates()
```

The result contains `Currency`, `CurrentRate`, `Updated`, and `Next` columns. `Updated` and `Next` are currently nullable because Forex Factory's initial sidebar payload exposes the current values but does not reliably expose its on-demand popover dates. This is a separate Forex Factory sidebar operation, not an alternate calendar extraction mechanism.

## Tests and checks

```powershell
uv run pytest -m "not integration" -q
uv run pytest tests/integration -q
uv run ruff check src tests
uv run ruff format --check src tests
```

Integration tests require Chrome and internet access.

## License

MIT
