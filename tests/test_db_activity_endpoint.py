import unittest
from datetime import date
from types import SimpleNamespace
from unittest.mock import patch

from fastapi.testclient import TestClient

import etf_performance_service


class _FakeCursor:
    def __init__(self, table_exists=True, updated_column_exists=False, added_rows=None, updated_rows=None):
        self._table_exists = table_exists
        self._updated_column_exists = updated_column_exists
        self._added_rows = added_rows or []
        self._updated_rows = updated_rows or []
        self._last_query = ""

    def execute(self, query, params=None):
        self._last_query = query.lower()

    def fetchone(self):
        if "information_schema.tables" in self._last_query:
            return (1 if self._table_exists else 0,)
        if "information_schema.columns" in self._last_query:
            return (1 if self._updated_column_exists else 0,)
        return (0,)

    def fetchall(self):
        if "date(created_at)" in self._last_query:
            return self._added_rows
        if "date(updated_at)" in self._last_query:
            return self._updated_rows
        return []

    def close(self):
        return None


class _FakeConn:
    def __init__(self, cursor):
        self._cursor = cursor

    def cursor(self):
        return self._cursor

    def close(self):
        return None


class DbActivityEndpointTests(unittest.TestCase):
    def setUp(self):
        self.client = TestClient(etf_performance_service.app)

    def test_returns_zero_filled_last_week_when_updated_column_missing(self):
        fake_cursor = _FakeCursor(
            table_exists=True,
            updated_column_exists=False,
            added_rows=[(date(2026, 7, 1), 3), (date(2026, 6, 29), 2)],
        )
        fake_conn = _FakeConn(fake_cursor)
        fake_mysql = SimpleNamespace(
            connector=SimpleNamespace(connect=lambda **_: fake_conn)
        )

        with patch.object(etf_performance_service, "mysql", fake_mysql), patch.object(
            etf_performance_service, "load_db_config", return_value={}
        ):
            response = self.client.get("/api/db-activity/last-week")

        self.assertEqual(response.status_code, 200)
        payload = response.json()

        self.assertEqual(payload["window_days"], 7)
        self.assertEqual(len(payload["daily"]), 7)
        self.assertFalse(payload["updated_supported"])
        self.assertEqual(payload["updated_column"], None)
        self.assertEqual(payload["total_added"], 5)
        self.assertEqual(payload["total_updated"], 0)

        day_map = {entry["date"]: entry for entry in payload["daily"]}
        self.assertEqual(day_map["2026-07-01"]["added"], 3)
        self.assertEqual(day_map["2026-06-29"]["added"], 2)

    def test_returns_note_when_table_missing(self):
        fake_cursor = _FakeCursor(table_exists=False)
        fake_conn = _FakeConn(fake_cursor)
        fake_mysql = SimpleNamespace(
            connector=SimpleNamespace(connect=lambda **_: fake_conn)
        )

        with patch.object(etf_performance_service, "mysql", fake_mysql), patch.object(
            etf_performance_service, "load_db_config", return_value={}
        ):
            response = self.client.get("/api/db-activity/last-week")

        self.assertEqual(response.status_code, 200)
        payload = response.json()
        self.assertEqual(payload["total_added"], 0)
        self.assertEqual(payload["total_updated"], 0)
        self.assertIn("does not exist", payload.get("note", ""))


if __name__ == "__main__":
    unittest.main()
