"""Structured Forex Factory central-bank-rate extraction."""

from __future__ import annotations

import asyncio
import json
import logging
import re
from datetime import date, datetime
from typing import Any

import nodriver as uc
import pandas as pd
from forex_domain import Currency

from .bankrate import BankRate

logger = logging.getLogger(__name__)

BANK_RATE_URL = "https://www.forexfactory.com/calendar"
BANK_RATE_READY_TIMEOUT_MS = 10_000
DOM_POLL_INTERVAL_MS = 100
BANK_RATE_COLUMNS = ["Currency", "CurrentRate", "Updated", "Next"]


class BankRateScrapeError(RuntimeError):
    """Raised when Forex Factory bank rates cannot be extracted safely."""


def bankrates_to_dataframe(rates: list[BankRate]) -> pd.DataFrame:
    """Convert bank-rate domain objects to the public DataFrame schema."""
    rows = [
        {
            "Currency": rate.currency,
            "CurrentRate": rate.current_rate,
            "Updated": rate.updated,
            "Next": rate.next_release,
        }
        for rate in rates
    ]
    return pd.DataFrame(rows, columns=BANK_RATE_COLUMNS)


async def scrape_bank_rates() -> pd.DataFrame:
    """Scrape current Forex Factory central-bank rates into a DataFrame.

    Forex Factory's calendar sidebar provides current values deterministically.
    The `Updated` and `Next` fields remain nullable because their optional popover
    is not part of the initial page payload.
    """
    browser = None
    try:
        browser = await uc.start()
        page = await browser.get(BANK_RATE_URL)
        result = await page.evaluate(_bank_rate_action(), await_promise=True)
        rates = _parse_bank_rate_payload(result)
        logger.info("Scraped %d Forex Factory bank rates", len(rates))
        return bankrates_to_dataframe(rates)
    except BankRateScrapeError:
        raise
    except Exception as exc:
        logger.error("Bank-rate browser session failed", exc_info=True)
        raise BankRateScrapeError(f"Bank-rate browser session failed: {exc}") from exc
    finally:
        if browser is not None:
            try:
                browser.stop()
                await asyncio.sleep(0)
            except Exception:
                logger.error("Could not close the bank-rate browser", exc_info=True)


def _bank_rate_action() -> str:
    """Return the page action that waits for and extracts current rates."""
    return f"""
(async () => {{
  const deadline = Date.now() + {BANK_RATE_READY_TIMEOUT_MS};
  const pollInterval = {DOM_POLL_INTERVAL_MS};
  while (Date.now() < deadline) {{
    const elements = Array.from(document.querySelectorAll('.bankrate__rate'));
    if (elements.length > 0) {{
      const rates = elements.map(element => ({{
        currency: element.dataset.currency || '',
        rate: (element.querySelector('.rate')?.innerText || '').trim()
      }}));
      return JSON.stringify({{ rates }});
    }}
    await new Promise(resolve => setTimeout(resolve, pollInterval));
  }}
  return JSON.stringify({{ error: 'Timed out waiting for Forex Factory bank rates' }});
}})()
"""


def _parse_bank_rate_payload(result: Any) -> list[BankRate]:
    """Validate a bank-rate page payload and build domain objects."""
    if not isinstance(result, str):
        raise BankRateScrapeError(f"Expected bank-rate JSON text, got {type(result).__name__}")
    try:
        payload = json.loads(result)
    except json.JSONDecodeError as exc:
        raise BankRateScrapeError("Forex Factory returned invalid bank-rate JSON") from exc
    if not isinstance(payload, dict):
        raise BankRateScrapeError("Forex Factory bank-rate payload is not an object")
    if payload.get("error"):
        raise BankRateScrapeError(str(payload["error"]))

    raw_rates = payload.get("rates")
    if not isinstance(raw_rates, list) or not raw_rates:
        raise BankRateScrapeError("Forex Factory bank-rate payload contains no rates")

    rates: list[BankRate] = []
    for index, raw_rate in enumerate(raw_rates):
        if not isinstance(raw_rate, dict):
            raise BankRateScrapeError(f"Bank-rate row {index} is not an object")
        currency_code = raw_rate.get("currency")
        rate_text = raw_rate.get("rate")
        if not isinstance(currency_code, str) or not isinstance(rate_text, str):
            raise BankRateScrapeError(f"Bank-rate row {index} contains invalid fields")
        try:
            currency = Currency(symbol=currency_code)
            current_rate = _parse_rate_percentage(rate_text)
        except ValueError as exc:
            raise BankRateScrapeError(f"Invalid bank-rate row {index}: {exc}") from exc
        rates.append(BankRate(currency=currency, current_rate=current_rate))
    return rates


def _parse_rate_percentage(rate_text: str) -> float:
    """Parse a displayed percentage such as ``4.00%`` into decimal form."""
    normalized = rate_text.replace("&lt;", "<").replace("&gt;", ">").strip()
    match = re.search(r"([+-]?\d+(?:\.\d+)?)%?", normalized)
    if not match:
        raise ValueError(f"Invalid rate percentage: {rate_text!r}")
    return float(match.group(1)) / 100.0


def _parse_updated_date(text: str) -> date | None:
    """Parse an ``on Month Day`` date from legacy bank-rate detail text."""
    match = re.search(
        r"on\s+([A-Z][a-z]+)\s+(\d{1,2})(?:,?\s+(\d{4}))?",
        text,
        re.IGNORECASE,
    )
    return _date_from_match(match, text, label="updated")


def _parse_next_date(text: str) -> date | None:
    """Parse a next-release date from legacy bank-rate detail text."""
    match = re.search(
        r"Next\s+Release[^\n]*\n\s*([A-Z][a-z]+)\s+(\d{1,2})(?:,?\s+(\d{4}))?",
        text,
        re.IGNORECASE,
    )
    return _date_from_match(match, text, label="next")


def _date_from_match(
    match: re.Match[str] | None,
    original_text: str,
    *,
    label: str,
) -> date | None:
    """Convert a three-group month/day/year regex match to a date."""
    if match is None:
        return None
    month_name = match.group(1)
    day = int(match.group(2))
    year = int(match.group(3)) if match.group(3) else datetime.now().year
    for date_format in ("%b %d %Y", "%B %d %Y"):
        try:
            return datetime.strptime(f"{month_name} {day} {year}", date_format).date()
        except ValueError:
            continue
    logger.debug("Could not parse %s date from: %s", label, original_text)
    return None
