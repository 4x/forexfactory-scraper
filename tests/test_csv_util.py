"""Tests for safe calendar CSV merging and persistence."""

from pathlib import Path

import pandas as pd
import pytest

from economic_calendar.utils.csv_util import (
    CSV_COLUMNS,
    CalendarCsvError,
    merge_new_data,
    read_existing_data,
    write_data_to_csv,
)


def _frame(**overrides: str) -> pd.DataFrame:
    """Build one public-schema calendar DataFrame row."""
    row = {
        "DateTime": "2026-07-10T08:30:00-07:00",
        "Currency": "USD",
        "Impact": "HIGH",
        "Event": "Employment Change",
        "Actual": "",
        "Forecast": "8K",
        "Previous": "5K",
        "Detail": "",
    }
    row.update(overrides)
    return pd.DataFrame([row], columns=CSV_COLUMNS)


def test_merge_new_data_refreshes_values_without_erasing_data() -> None:
    """Refresh mutable observations and preserve populated cached details."""
    existing = _frame(Forecast="7K", Detail="Source: Statistics office")
    incoming = _frame(Actual="10K", Forecast="8K", Detail="")

    merged = merge_new_data(existing, incoming)

    assert len(merged) == 1
    assert merged.iloc[0]["Actual"] == "10K"
    assert merged.iloc[0]["Forecast"] == "8K"
    assert merged.iloc[0]["Detail"] == "Source: Statistics office"


def test_write_and_read_calendar_csv(tmp_path: Path) -> None:
    """Round-trip the stable schema through an atomic CSV write."""
    csv_path = tmp_path / "nested" / "calendar.csv"

    write_data_to_csv(_frame(), csv_path)
    result = read_existing_data(csv_path)

    assert list(result.columns) == CSV_COLUMNS
    assert result.iloc[0]["Currency"] == "USD"
    assert not (csv_path.parent / ".calendar.csv.tmp").exists()


def test_read_existing_data_rejects_missing_columns(tmp_path: Path) -> None:
    """Do not silently overwrite an incompatible or corrupted cache."""
    csv_path = tmp_path / "calendar.csv"
    pd.DataFrame([{"Event": "Employment Change"}]).to_csv(csv_path, index=False)

    with pytest.raises(CalendarCsvError, match="missing columns"):
        read_existing_data(csv_path)
