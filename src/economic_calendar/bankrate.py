"""Bank rate data models and utilities for ForexFactory."""
from dataclasses import dataclass
from datetime import date
from typing import Optional
from forex_domain import Currency


@dataclass
class BankRate:
    """Represents a central bank interest rate from ForexFactory."""
    currency: Currency
    current_rate: float  # As decimal, e.g., 0.04 for 4%
    updated: Optional[date] = None  # Date of last change
    next_release: Optional[date] = None  # Date of next announcement
