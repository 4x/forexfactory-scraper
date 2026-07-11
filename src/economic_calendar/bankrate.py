"""Bank rate data models and utilities for ForexFactory."""

from dataclasses import dataclass
from datetime import date

from forex_domain import Currency


@dataclass(frozen=True, slots=True)
class BankRate:
    """Represents a central bank interest rate from ForexFactory."""

    currency: Currency
    current_rate: float  # As decimal, e.g., 0.04 for 4%
    updated: date | None = None  # Date of last change
    next_release: date | None = None  # Date of next announcement
