"""CSV persistence helpers for economic calendar DataFrames."""

from __future__ import annotations

from os import PathLike
from pathlib import Path
from typing import Any

import pandas as pd

CSV_COLUMNS = [
    "DateTime",
    "Currency",
    "Impact",
    "Event",
    "Actual",
    "Forecast",
    "Previous",
    "Detail",
]
EVENT_KEY_COLUMNS = ("DateTime", "Currency", "Event")
REFRESHABLE_COLUMNS = ("Impact", "Actual", "Forecast", "Previous", "Detail")


class CalendarCsvError(RuntimeError):
    """Raised when calendar CSV data cannot be read or written safely."""


def empty_calendar_dataframe() -> pd.DataFrame:
    """Return an empty DataFrame with the public calendar schema."""
    return pd.DataFrame(columns=CSV_COLUMNS)


def read_existing_data(csv_file: str | PathLike[str]) -> pd.DataFrame:
    """Read and validate an existing calendar CSV, or return an empty frame."""
    path = Path(csv_file)
    if not path.exists():
        return empty_calendar_dataframe()

    try:
        data = pd.read_csv(path, dtype=str, keep_default_na=False)
    except (OSError, pd.errors.ParserError, UnicodeError) as exc:
        raise CalendarCsvError(f"Could not read calendar CSV {path}: {exc}") from exc

    missing_columns = [column for column in CSV_COLUMNS if column not in data.columns]
    if missing_columns:
        joined = ", ".join(missing_columns)
        raise CalendarCsvError(f"Calendar CSV {path} is missing columns: {joined}")
    return data.loc[:, CSV_COLUMNS].copy()


def write_data_to_csv(data: pd.DataFrame, csv_file: str | PathLike[str]) -> None:
    """Atomically write calendar data in timestamp order."""
    path = Path(csv_file)
    path.parent.mkdir(parents=True, exist_ok=True)
    normalized = _with_schema(data).sort_values(by="DateTime", kind="stable")
    temporary_path = path.with_name(f".{path.name}.tmp")
    try:
        normalized.to_csv(temporary_path, index=False)
        temporary_path.replace(path)
    except (OSError, ValueError) as exc:
        temporary_path.unlink(missing_ok=True)
        raise CalendarCsvError(f"Could not write calendar CSV {path}: {exc}") from exc


def merge_new_data(existing_data: pd.DataFrame, new_data: pd.DataFrame) -> pd.DataFrame:
    """Merge new observations, refreshing every newly populated event value.

    Events are matched by timestamp, currency, and name. A blank value from the
    latest scrape does not erase an older populated value.
    """
    existing = _with_schema(existing_data).reset_index(drop=True)
    incoming = _with_schema(new_data).reset_index(drop=True)
    if existing.empty:
        return incoming

    key_locations: dict[tuple[str, str, str], tuple[str, int]] = {
        _event_key(row): ("existing", index) for index, row in existing.iterrows()
    }
    appended_rows: list[dict[str, Any]] = []

    for _, row in incoming.iterrows():
        key = _event_key(row)
        location = key_locations.get(key)
        if location is None:
            key_locations[key] = ("appended", len(appended_rows))
            appended_rows.append(row.to_dict())
            continue

        collection, row_index = location
        for column in REFRESHABLE_COLUMNS:
            value = row[column]
            if _has_value(value):
                if collection == "existing":
                    existing.at[row_index, column] = value
                else:
                    appended_rows[row_index][column] = value

    if appended_rows:
        existing = pd.concat(
            [existing, pd.DataFrame(appended_rows, columns=CSV_COLUMNS)],
            ignore_index=True,
        )
    return existing.loc[:, CSV_COLUMNS]


def _with_schema(data: pd.DataFrame) -> pd.DataFrame:
    """Validate and normalize a DataFrame to the public calendar schema."""
    missing_columns = [column for column in CSV_COLUMNS if column not in data.columns]
    if missing_columns:
        joined = ", ".join(missing_columns)
        raise CalendarCsvError(f"Calendar DataFrame is missing columns: {joined}")
    return data.loc[:, CSV_COLUMNS].copy()


def _event_key(row: pd.Series) -> tuple[str, str, str]:
    """Build the stable public event key used by legacy calendar CSV files."""
    return tuple(str(row[column]).strip() for column in EVENT_KEY_COLUMNS)


def _has_value(value: Any) -> bool:
    """Return whether a scraped value should refresh cached data."""
    return not pd.isna(value) and bool(str(value).strip())
