"""Logging helpers for economic-calendar entry points."""

import logging

from hawaiifx_logging import configure_logging as configure_hawaiifx_logging


def configure_logging(level: str | int | None = None) -> None:
    """Configure economic-calendar logging with the shared HawaiiFX handler."""
    configure_hawaiifx_logging(
        app_names=("economic_calendar",),
        app_level=level,
        library_level=logging.WARNING,
    )
