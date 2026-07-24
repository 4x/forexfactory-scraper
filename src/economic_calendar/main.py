"""Command-line entry point for the Forex Factory scraper."""

from __future__ import annotations

import argparse
import asyncio
import logging
from datetime import datetime
from pathlib import Path

from hawaiifx_environment import load_application_environment

from .scraper import CalendarScrapeError, calendar_cache_path, scrape_range_pandas
from .utils.csv_util import CalendarCsvError
from .utils.logging import configure_logging

logger = logging.getLogger(__name__)
DEFAULT_PACKAGE_ENV_PATH = Path(__file__).resolve().parents[2] / ".env"


def build_parser() -> argparse.ArgumentParser:
    """Build the economic-calendar command-line parser."""
    parser = argparse.ArgumentParser(description="Forex Factory calendar scraper")
    parser.add_argument(
        "--start",
        type=datetime.fromisoformat,
        required=True,
        help="Start date in YYYY-MM-DD format",
    )
    parser.add_argument(
        "--end",
        type=datetime.fromisoformat,
        required=True,
        help="End date in YYYY-MM-DD format",
    )
    parser.add_argument(
        "--csv",
        default=None,
        help="Output CSV file; defaults to the package-owned shared cache",
    )
    parser.add_argument(
        "--details",
        action="store_true",
        help="Include event detail tables",
    )
    return parser


async def main(argv: list[str] | None = None) -> int:
    """Run the calendar CLI and return its process exit code."""
    load_application_environment(DEFAULT_PACKAGE_ENV_PATH)
    configure_logging()
    logging.getLogger("nodriver").setLevel(logging.WARNING)
    logging.getLogger("websockets").setLevel(logging.WARNING)
    arguments = build_parser().parse_args(argv)

    try:
        data = await scrape_range_pandas(
            arguments.start,
            arguments.end,
            output_csv=arguments.csv,
            scrape_details=arguments.details,
        )
    except (CalendarScrapeError, CalendarCsvError, ValueError) as exc:
        logger.error("Calendar scrape failed: %s", exc)
        return 1

    destination = Path(arguments.csv) if arguments.csv else calendar_cache_path()
    print(f"Scraped {len(data)} events to {destination}")
    return 0


def run() -> None:
    """Execute the asynchronous CLI as a console-script entry point."""
    raise SystemExit(asyncio.run(main()))


if __name__ == "__main__":
    run()
