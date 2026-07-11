"""Unit tests for bank rate parsing functions."""

import unittest
from datetime import date

from economic_calendar.bankrate_scraper import (
    _parse_next_date,
    _parse_rate_percentage,
    _parse_updated_date,
)


class TestBankRateParsing(unittest.TestCase):
    """Unit tests for bank rate parsing utilities."""

    def test_parse_rate_percentage_normal(self):
        """Test parsing normal percentage strings."""
        self.assertAlmostEqual(_parse_rate_percentage("4.00%"), 0.04)
        self.assertAlmostEqual(_parse_rate_percentage("2.25%"), 0.0225)
        self.assertAlmostEqual(_parse_rate_percentage("0.50%"), 0.005)

    def test_parse_rate_percentage_less_than(self):
        """Test parsing '<X%' format."""
        self.assertAlmostEqual(_parse_rate_percentage("<0.50%"), 0.005)
        self.assertAlmostEqual(_parse_rate_percentage("&lt;0.50%"), 0.005)

    def test_parse_rate_percentage_zero(self):
        """Test parsing zero rate."""
        self.assertAlmostEqual(_parse_rate_percentage("0.00%"), 0.0)

    def test_parse_rate_percentage_negative(self):
        """Test parsing a negative central-bank rate."""
        self.assertAlmostEqual(_parse_rate_percentage("-0.25%"), -0.0025)

    def test_parse_rate_percentage_no_percent_sign(self):
        """Test parsing without percent sign."""
        self.assertAlmostEqual(_parse_rate_percentage("4.00"), 0.04)
        self.assertAlmostEqual(_parse_rate_percentage("2.25"), 0.0225)

    def test_parse_updated_date_with_year(self):
        """Test parsing updated date with year specified."""
        text = "Unchanged on Nov 6, 2025"
        result = _parse_updated_date(text)
        self.assertEqual(result, date(2025, 11, 6))

    def test_parse_updated_date_without_year(self):
        """Test parsing updated date without year (uses current year)."""
        text = "Unchanged on Nov 6"
        result = _parse_updated_date(text)
        self.assertIsNotNone(result)
        self.assertEqual(result.month, 11)
        self.assertEqual(result.day, 6)

    def test_parse_updated_date_full_month(self):
        """Test parsing with full month name."""
        text = "Changed on November 6, 2025"
        result = _parse_updated_date(text)
        self.assertEqual(result, date(2025, 11, 6))

    def test_parse_updated_date_not_found(self):
        """Test parsing when no date is found."""
        text = "No date here"
        result = _parse_updated_date(text)
        self.assertIsNone(result)

    def test_parse_next_date(self):
        """Test parsing next release date."""
        text = "Next Release\n\nDec 18"
        result = _parse_next_date(text)
        self.assertIsNotNone(result)
        self.assertEqual(result.month, 12)
        self.assertEqual(result.day, 18)

    def test_parse_next_date_with_year(self):
        """Test parsing next date with year."""
        text = "Next Release\n\nDec 18, 2025"
        result = _parse_next_date(text)
        self.assertEqual(result, date(2025, 12, 18))

    def test_parse_next_date_full_month(self):
        """Test parsing next date with full month name."""
        text = "Next Release\n\nDecember 18, 2025"
        result = _parse_next_date(text)
        self.assertEqual(result, date(2025, 12, 18))

    def test_parse_next_date_not_found(self):
        """Test parsing when next date is not found."""
        text = "Some other text"
        result = _parse_next_date(text)
        self.assertIsNone(result)


if __name__ == "__main__":
    unittest.main()
