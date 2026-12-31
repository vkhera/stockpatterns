import unittest
from unittest.mock import patch

import pandas as pd
from fastapi.testclient import TestClient
from plotly.subplots import make_subplots

import etf_performance_service as service


class DashboardTests(unittest.TestCase):
    def test_dashboards_handle_optional_weekly_performance_columns(self):
        rows = [
            {
                "ETF_Ticker": "LOW",
                "ETF_Name": "Lower",
                "Group": "Test",
                "AUM": "$1B",
                "AUM_Billions": 1.0,
                "1_Week_Performance_%": 1.0,
                "1_Month_Performance_%": 4.0,
                "6_Month_Performance_%": 5.0,
                "YTD_Performance_%": 6.0,
                "Trend_SMA": "Uptrend",
            },
            {
                "ETF_Ticker": "HIGH",
                "ETF_Name": "Higher",
                "Group": "Test",
                "AUM": "$2B",
                "AUM_Billions": 2.0,
                "1_Week_Performance_%": 2.0,
                "1_Month_Performance_%": 7.0,
                "6_Month_Performance_%": 8.0,
                "YTD_Performance_%": 9.0,
                "Trend_SMA": "Uptrend",
            },
        ]
        client = TestClient(service.app)
        optional_columns = ("2_Week_Performance_%", "3_Week_Performance_%")

        for path, loader in (
            ("/dashboard", "load_etf_data"),
            ("/indiadashboard", "load_india_etf_data"),
        ):
            for present in ((), optional_columns[:1], optional_columns[1:], optional_columns):
                with self.subTest(path=path, optional_columns=present):
                    df = pd.DataFrame(rows)
                    for column in present:
                        df[column] = ["3.0", "4.0"]
                    df = service._normalize_etf_dataframe(df)
                    with patch.object(service, loader, return_value=(df, "30122026", {})), \
                         patch.object(service, "get_holdings_changes_for_etfs", return_value={}), \
                         patch.object(service, "_fetch_prices_for_changes", return_value={}):
                        response = client.get(path)

                    self.assertEqual(response.status_code, 200)
                    table = response.text.split("<table", 1)[1].split("</table>", 1)[0]
                    for column in optional_columns:
                        self.assertIn(column, table)
                    for weeks, column in zip((2, 3), optional_columns):
                        self.assertIn(f"Test - {weeks} Week Performance", response.text)
                        if column in present:
                            self.assertIn(f'"name":"{weeks} Week"', response.text)
                            self.assertIn("4.0", table)
                        else:
                            self.assertIn("N/A", table)
                    self.assertEqual("not available in this data" in response.text, len(present) < 2)
                    self.assertLess(table.index("HIGH"), table.index("LOW"))
                    self.assertIn("1_Month_Performance_%", table)
                    self.assertEqual("AUM" in table, path == "/dashboard")

    def test_top_performers_limits_rows_to_twenty(self):
        df = pd.DataFrame({
            "ETF_Ticker": [f"ETF{i}" for i in range(25)],
            "ETF_Name": ["Name"] * 25,
            "Group": ["Test"] * 25,
            "1_Week_Performance_%": list(range(25)),
            "2_Week_Performance_%": list(range(25)),
            "3_Week_Performance_%": list(range(25)),
            "1_Month_Performance_%": list(range(25)),
        })
        result = service._top_performers(df)
        self.assertEqual(len(result), 20)
        self.assertEqual(result["ETF_Ticker"].tolist(), [f"ETF{i}" for i in range(24, 4, -1)])

    def test_weekly_chart_traces_use_correct_values_and_axes(self):
        data = pd.DataFrame({
            "ETF_Ticker": ["TEST"],
            "2_Week_Performance_%": [12.5],
            "3_Week_Performance_%": [-3.75],
        })
        fig = make_subplots(rows=3, cols=2)
        service._add_weekly_performance_traces(fig, data, [["Name"]], "hover")
        self.assertEqual([(t.name, list(t.x), t.xaxis) for t in fig.data], [
            ("2 Week", [12.5], "x2"),
            ("3 Week", [-3.75], "x3"),
        ])


if __name__ == "__main__":
    unittest.main()
