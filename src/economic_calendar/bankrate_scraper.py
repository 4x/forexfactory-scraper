"""Scraper for ForexFactory central bank rates."""
import asyncio
import logging
import re
import pandas as pd
from datetime import datetime, date
from typing import Optional
import nodriver as uc
from forex_domain import Currency
from .bankrate import BankRate

logger = logging.getLogger(__name__)


def bankrates_to_dataframe(rates: list[BankRate]) -> pd.DataFrame:
    """
    Convert list of BankRates to DataFrame.

    Args:
        rates: List of BankRate objects

    Returns:
        DataFrame with columns: Currency, CurrentRate, Updated, Next
    """
    if not rates:
        return pd.DataFrame(columns=["Currency", "CurrentRate", "Updated", "Next"])

    data = []
    for r in rates:
        data.append({
            "Currency": r.currency,  # Keep as Currency object
            "CurrentRate": r.current_rate,
            "Updated": r.updated,
            "Next": r.next_release
        })

    return pd.DataFrame(data)


async def scrape_bank_rates() -> pd.DataFrame:
    """
    Scrape ForexFactory central bank rates and return DataFrame.

    Returns:
        DataFrame with columns: Currency, CurrentRate, Updated, Next
        - Currency: Currency object (not string)
        - CurrentRate: float (e.g., 0.04 for 4%)
        - Updated: date object for last change
        - Next: date object for next release
    """
    browser = await uc.start()
    page = await browser.get('https://www.economic_calendar.com/market')

    try:
        # Wait for page to load
        await asyncio.sleep(2.0)

        # Get list of all currencies
        js_get_currencies = """
        (() => {
            const rates = Array.from(document.querySelectorAll('.bankrate__rate'));
            return rates.map(r => r.getAttribute('data-currency')).filter(c => c);
        })();
        """

        currencies_result = await page.evaluate(js_get_currencies)
        logger.debug(f"Raw currencies result: {currencies_result}")

        # Parse the result (nodriver returns nested format)
        currencies = []
        if isinstance(currencies_result, dict) and currencies_result.get("type") == "array":
            # Format: {'type': 'array', 'value': [{'type': 'string', 'value': 'GBP'}, ...]}
            for item in currencies_result.get("value", []):
                if isinstance(item, dict) and "value" in item:
                    currencies.append(item["value"])
                elif isinstance(item, str):
                    currencies.append(item)
        elif isinstance(currencies_result, list):
            # Direct list format
            for item in currencies_result:
                if isinstance(item, dict) and "value" in item:
                    currencies.append(item["value"])
                elif isinstance(item, str):
                    currencies.append(item)

        logger.info(f"Found {len(currencies)} bank rates: {currencies}")

        rates: list[BankRate] = []

        for currency_code in currencies:
            try:
                rate = await _scrape_single_rate(page, currency_code)
                if rate:
                    rates.append(rate)
                    logger.debug(f"Scraped {currency_code}: {rate}")
            except Exception as e:
                logger.warning(f"Failed to scrape {currency_code}: {e}", exc_info=True)

        logger.info(f"Successfully scraped {len(rates)} bank rates")
        return bankrates_to_dataframe(rates)

    finally:
        # Close browser gracefully
        try:
            await browser.close()
        except Exception as e:
            logger.debug(f"Error closing browser: {e}")


async def _scrape_single_rate(page, currency_code: str) -> Optional[BankRate]:
    """
    Scrape a single bank rate by clicking and extracting details.

    Args:
        page: Browser page object
        currency_code: Currency code (e.g., 'GBP', 'USD')

    Returns:
        BankRate object or None if scraping failed
    """
    # JavaScript to get current rate and click for details
    js_click_and_get = f"""
    (() => {{
        const rateEl = document.querySelector('.bankrate__rate[data-currency="{currency_code}"]');
        if (!rateEl) return {{ error: 'Rate element not found' }};

        // Get current rate from the progress bar
        const rateSpan = rateEl.querySelector('.rate');
        const rateText = rateSpan ? rateSpan.innerText.trim() : '';

        // Click the country link to load details
        const countryLink = rateEl.querySelector('.bankrate__country');
        if (countryLink) {{
            countryLink.click();
        }}

        return {{
            rateText: rateText,
            clicked: !!countryLink
        }};
    }})();
    """

    click_result = await page.evaluate(js_click_and_get)
    logger.debug(f"Click result for {currency_code}: {click_result}")

    # Parse the result
    rate_text = ""
    if isinstance(click_result, list):
        # Format: [['rateText', {...}], ['clicked', {...}]]
        result_dict = {k: v for k, v in click_result}
        rate_obj = result_dict.get("rateText", {})
        if isinstance(rate_obj, dict) and "value" in rate_obj:
            rate_text = rate_obj["value"]
        elif isinstance(rate_obj, str):
            rate_text = rate_obj
    elif isinstance(click_result, dict):
        rate_text = click_result.get("rateText", "")

    # Wait for AJAX to load details
    await asyncio.sleep(0.5)

    # Extract details
    js_get_details = f"""
    (() => {{
        const rateEl = document.querySelector('.bankrate__rate[data-currency="{currency_code}"]');
        if (!rateEl) return {{ error: 'Rate element not found' }};

        const infoContainer = rateEl.querySelector('.bankrate__infocontainer');
        if (!infoContainer) return {{ error: 'Info container not found' }};

        const allText = infoContainer.innerText || '';

        return {{
            allText: allText
        }};
    }})();
    """

    details_result = await page.evaluate(js_get_details)
    logger.debug(f"Details result for {currency_code}: {details_result}")

    # Parse details
    all_text = ""
    if isinstance(details_result, list):
        result_dict = {k: v for k, v in details_result}
        text_obj = result_dict.get("allText", {})
        if isinstance(text_obj, dict) and "value" in text_obj:
            all_text = text_obj["value"]
        elif isinstance(text_obj, str):
            all_text = text_obj
    elif isinstance(details_result, dict):
        all_text = details_result.get("allText", "")

    # Parse rate percentage to float
    current_rate = _parse_rate_percentage(rate_text)

    # Parse dates from text
    updated_date = _parse_updated_date(all_text)
    next_date = _parse_next_date(all_text)

    # Create Currency object
    try:
        currency = Currency(symbol=currency_code)
    except Exception:
        logger.warning(f"Invalid currency code: {currency_code}")
        return None

    return BankRate(
        currency=currency,
        current_rate=current_rate,
        updated=updated_date,
        next_release=next_date
    )


def _parse_rate_percentage(rate_text: str) -> float:
    """
    Parse rate percentage string to float.

    Args:
        rate_text: Rate string like "4.00%" or "<0.50%"

    Returns:
        Rate as decimal (e.g., 0.04 for 4%)
    """
    # Remove HTML entities and clean up
    rate_text = rate_text.replace("&lt;", "<").replace("&gt;", ">").strip()

    # Handle special cases
    if "<" in rate_text or ">" in rate_text:
        # Extract number from "<0.50%" -> 0.50
        match = re.search(r'[\d.]+', rate_text)
        if match:
            rate_text = match.group(0)
        else:
            return 0.0

    # Extract percentage value
    match = re.search(r'([\d.]+)%?', rate_text)
    if match:
        percentage = float(match.group(1))
        return percentage / 100.0

    return 0.0


def _parse_updated_date(text: str) -> Optional[date]:
    """
    Parse the updated date from detail text.

    Args:
        text: Text containing "Unchanged on Nov 6" or similar

    Returns:
        date object or None
    """
    # Look for "on Nov 6" or "on Nov 6, 2025" or similar
    # The current year is assumed if not specified
    current_year = datetime.now().year

    # Pattern: "on MonthName Day" or "on MonthName Day, Year"
    match = re.search(r'on\s+([A-Z][a-z]+)\s+(\d{1,2})(?:,?\s+(\d{4}))?', text, re.IGNORECASE)
    if match:
        month_name = match.group(1)
        day = int(match.group(2))
        year = int(match.group(3)) if match.group(3) else current_year

        # Parse month name
        try:
            date_str = f"{month_name} {day} {year}"
            parsed_date = datetime.strptime(date_str, "%b %d %Y").date()
            return parsed_date
        except ValueError:
            # Try full month name
            try:
                date_str = f"{month_name} {day} {year}"
                parsed_date = datetime.strptime(date_str, "%B %d %Y").date()
                return parsed_date
            except ValueError:
                logger.debug(f"Could not parse updated date from: {text}")

    return None


def _parse_next_date(text: str) -> Optional[date]:
    """
    Parse the next release date from detail text.

    Args:
        text: Text containing "Next Release" section with "Dec 18" or similar

    Returns:
        date object or None
    """
    # Look for "Next Release" followed by "MonthName Day" or "MonthName Day, Year"
    current_year = datetime.now().year

    # Find the "Next Release" section and extract the date after it
    match = re.search(r'Next\s+Release[^\n]*\n\s*([A-Z][a-z]+)\s+(\d{1,2})(?:,?\s+(\d{4}))?', text, re.IGNORECASE)
    if match:
        month_name = match.group(1)
        day = int(match.group(2))
        year = int(match.group(3)) if match.group(3) else current_year

        try:
            date_str = f"{month_name} {day} {year}"
            parsed_date = datetime.strptime(date_str, "%b %d %Y").date()
            return parsed_date
        except ValueError:
            # Try full month name
            try:
                date_str = f"{month_name} {day} {year}"
                parsed_date = datetime.strptime(date_str, "%B %d %Y").date()
                return parsed_date
            except ValueError:
                logger.debug(f"Could not parse next date from: {text}")

    return None
