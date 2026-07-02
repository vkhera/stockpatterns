import unittest

from indian_etf_analysis import build_52_week_high_summary


class FiftyTwoWeekHighSummaryTests(unittest.TestCase):
    def test_summary_counts_and_sorts_descending(self):
        rows = [
            {"date": "2026-06-01", "ticker": "RELIANCE.NS", "close": 2800.0, "high_52w": 2800.0},
            {"date": "2026-06-02", "ticker": "RELIANCE.NS", "close": 2820.0, "high_52w": 2820.0},
            {"date": "2026-06-03", "ticker": "TCS.NS", "close": 3950.0, "high_52w": 3950.0},
            {"date": "2026-06-04", "ticker": "INFY.NS", "close": 1560.0, "high_52w": 1560.0},
            {"date": "2026-06-05", "ticker": "RELIANCE.NS", "close": 2840.0, "high_52w": 2840.0},
        ]

        summary = build_52_week_high_summary(rows, lookback_days=90)

        self.assertEqual(len(summary), 1)
        self.assertEqual(summary[0]["ticker"], "RELIANCE.NS")
        self.assertEqual(summary[0]["count"], 3)


if __name__ == "__main__":
    unittest.main()
