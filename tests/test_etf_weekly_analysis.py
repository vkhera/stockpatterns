import tempfile
import unittest
from unittest.mock import patch

import pandas as pd

import indian_etf_analysis as india
import leveraged_etf_analysis as us


class WeeklyAnalysisTests(unittest.TestCase):
    def test_us_analysis_writes_and_persists_weekly_returns(self):
        with tempfile.TemporaryDirectory() as output_dir, \
             patch.multiple(
                 us,
                 OUTPUT_DIR=output_dir,
                 LEVERAGED_ETFS=[("TEST", "UNDER")],
                 COUNTRY_ETFS=[],
                 SECTOR_ETFS=[],
                 SUBSECTOR_ETFS=[],
                 THEMATIC_ETFS=[],
             ), \
             patch.object(us, "get_etf_performance", side_effect=lambda ticker, days: float(days)) as returns, \
             patch.object(us, "get_ytd_return", return_value=1.0), \
             patch.object(us, "get_etf_name", return_value="Test"), \
             patch.object(us, "get_aum_multiple_sources", return_value=(1.0, "test")), \
             patch.object(us, "calculate_trend_sma", return_value="Uptrend"), \
             patch.object(us, "calculate_trend_ma_crossover", return_value="Uptrend"), \
             patch.object(us, "calculate_trend_linear_regression", return_value="Uptrend"), \
             patch.object(us, "calculate_trend_momentum", return_value="Uptrend"), \
             patch.object(us, "persist_analysis_with_fallback", return_value={}) as persist, \
             patch.object(us, "print_persistence_summary"), \
             patch.object(us, "_store_top_worst_performers"):
            output_path = us.analyze_all_etfs()
            csv_row = pd.read_csv(output_path).iloc[0]
            db_row = persist.call_args.args[0].iloc[0]

        self.assertEqual([call.args[1] for call in returns.call_args_list], [7, 14, 21, 30, 182])
        for row in (csv_row, db_row):
            self.assertEqual(row["2_Week_Performance_%"], 14.0)
            self.assertEqual(row["3_Week_Performance_%"], 21.0)

    def test_india_analysis_writes_and_persists_weekly_returns(self):
        def period_return(ticker, start, end):
            return float((end - start).days)

        with tempfile.TemporaryDirectory() as output_dir, \
             patch.multiple(india, OUTPUT_DIR=output_dir, INDIA_ETFS={"Test": ["TEST"]}, ERROR_FLAGS={}), \
             patch.object(india, "load_exclusions", return_value={}), \
             patch.object(india, "select_primary_tickers", side_effect=lambda tickers: tickers), \
             patch.object(india, "has_recent_history", return_value=True), \
             patch.object(india, "get_return", side_effect=period_return) as returns, \
             patch.object(india, "get_ytd_return", return_value=1.0), \
             patch.object(india, "get_etf_name", return_value="Test"), \
             patch.object(india, "calculate_trend_sma", return_value="Uptrend"), \
             patch.object(india, "get_annualized_std", return_value=1.0), \
             patch.object(india, "persist_analysis_with_fallback", return_value={}) as persist, \
             patch.object(india, "print_persistence_summary"):
            output_path = india.analyze_indian_etfs()
            csv_row = pd.read_csv(output_path).iloc[0]
            db_row = persist.call_args.args[0].iloc[0]

        self.assertEqual([(call.args[2] - call.args[1]).days for call in returns.call_args_list], [7, 14, 21, 30, 182])
        for row in (csv_row, db_row):
            self.assertEqual(row["2_Week_Performance_%"], 14.0)
            self.assertEqual(row["3_Week_Performance_%"], 21.0)


if __name__ == "__main__":
    unittest.main()
