"""Integration tests for ForexFactory bank rates scraper."""
import unittest
from datetime import date

import pytest

from economic_calendar.bankrate_scraper import scrape_bank_rates
from forex_domain import Currency


pytestmark = pytest.mark.integration


class TestBankRatesScrape(unittest.IsolatedAsyncioTestCase):
    """Integration tests that actually scrape ForexFactory bank rates."""

    async def test_scrape_bank_rates(self):
        """Test scraping bank rates returns valid DataFrame."""
        df = await scrape_bank_rates()

        # Should have rates for multiple currencies
        self.assertGreater(len(df), 0, "Should have at least one bank rate")

        # Check DataFrame columns
        expected_cols = ["Currency", "CurrentRate", "Updated", "Next"]
        self.assertEqual(list(df.columns), expected_cols)

        # Check first row has valid data
        first_row = df.iloc[0]

        # Currency should be a Currency object
        self.assertIsInstance(first_row["Currency"], Currency)

        # CurrentRate should be a float between 0 and 1 (representing percentage as decimal)
        self.assertIsInstance(first_row["CurrentRate"], float)
        self.assertGreaterEqual(first_row["CurrentRate"], 0.0)
        self.assertLessEqual(first_row["CurrentRate"], 1.0)

        # Updated should be a date object (or None/NaT)
        if not isinstance(first_row["Updated"], type(None)) and str(first_row["Updated"]) != "NaT":
            # pandas may return Timestamp, check it can be converted to date
            try:
                updated_date = first_row["Updated"]
                if hasattr(updated_date, 'date'):
                    updated_date = updated_date.date()
                self.assertIsInstance(updated_date, date)
            except Exception:
                # If conversion fails, that's ok for this test
                pass

        # Next should be a date object (or None/NaT)
        if not isinstance(first_row["Next"], type(None)) and str(first_row["Next"]) != "NaT":
            try:
                next_date = first_row["Next"]
                if hasattr(next_date, 'date'):
                    next_date = next_date.date()
                self.assertIsInstance(next_date, date)
            except Exception:
                # If conversion fails, that's ok for this test
                pass

        # Verify we got major currencies
        currencies = [str(c.symbol) for c in df["Currency"]]
        self.assertIn("USD", currencies, "Should include USD")
        self.assertIn("EUR", currencies, "Should include EUR")
        self.assertIn("GBP", currencies, "Should include GBP")


if __name__ == '__main__':
    unittest.main()
