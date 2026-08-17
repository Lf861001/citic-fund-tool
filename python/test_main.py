import gc
import sqlite3
import tempfile
import unittest
from contextlib import closing
from datetime import date, timedelta
from pathlib import Path

import main


class YieldHistoryTests(unittest.TestCase):
    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        self.original_db_path = main.DB_PATH
        main.DB_PATH = Path(self.temp_dir.name) / "test.db"
        main.init_db()

    def tearDown(self):
        main.DB_PATH = self.original_db_path
        gc.collect()
        self.temp_dir.cleanup()

    def add_product(self, code="TEST001"):
        with closing(sqlite3.connect(main.DB_PATH)) as conn, conn:
            conn.execute(
                """
                INSERT INTO products (code, name, source, fetched_at, risk_label, status_label)
                VALUES (?, '测试产品', 'test', '2026-08-15T00:00:00Z', '低风险', '开放期')
                """,
                (code,),
            )

    def add_history(self, code, count, income_unit=0.5, source_url="https://example.test/official"):
        start = date(2026, 1, 1)
        rows = [
            (
                code,
                (start + timedelta(days=index)).isoformat(),
                income_unit,
                0.018,
                "官方测试来源",
                source_url,
                "2026-08-15T00:00:00Z",
            )
            for index in range(count)
        ]
        with closing(sqlite3.connect(main.DB_PATH)) as conn, conn:
            conn.executemany(
                """
                INSERT INTO yield_history (
                    product_code, observation_date, income_unit, income_rate,
                    source_name, source_url, collected_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(product_code, observation_date) DO UPDATE SET
                    income_unit = excluded.income_unit
                """,
                rows,
            )

    def test_source_dates_are_normalized_and_invalid_values_are_rejected(self):
        self.assertEqual(main.normalize_source_date("20260815"), "2026-08-15")
        self.assertEqual(main.normalize_source_date("2026/08/15"), "2026-08-15")
        self.assertIsNone(main.normalize_source_date("20260230"))

    def test_interval_requires_complete_observation_count(self):
        observations = [
            ((date(2026, 1, 1) + timedelta(days=index)).isoformat(), 0.5)
            for index in range(29)
        ]
        self.assertIsNone(main.calculate_annualized_return(observations, 30))
        observations.append((date(2026, 1, 30).isoformat(), 0.5))
        expected = (1.00005**30) ** (365 / 30) - 1
        self.assertAlmostEqual(main.calculate_annualized_return(observations, 30), expected, places=12)

    def test_recorded_interval_is_available_before_full_month(self):
        observations = [("2026-08-15", 0.5)]
        expected = 1.00005**365 - 1
        self.assertAlmostEqual(
            main.calculate_recorded_annualized_return(observations, 30), expected, places=12
        )

    def test_history_upsert_and_filters(self):
        self.add_product("ENOUGH")
        self.add_product("SHORT")
        self.add_history("ENOUGH", 90)
        self.add_history("ENOUGH", 90, income_unit=0.5)
        self.add_history("SHORT", 29)
        main.refresh_history_metrics()

        with closing(sqlite3.connect(main.DB_PATH)) as conn, conn:
            count = conn.execute(
                "SELECT COUNT(*) FROM yield_history WHERE product_code = 'ENOUGH'"
            ).fetchone()[0]
            metrics = conn.execute(
                """
                SELECT annualized_1m, annualized_3m, history_observation_count
                FROM products WHERE code = 'ENOUGH'
                """
            ).fetchone()
        self.assertEqual(count, 90)
        self.assertEqual(metrics[2], 90)
        self.assertIsNotNone(metrics[0])
        self.assertIsNotNone(metrics[1])

        items, total = main.get_products(min_annualized_1m=0)
        self.assertEqual(total, 1)
        self.assertEqual(items[0]["code"], "ENOUGH")
        items, total = main.get_products(min_annualized_3m=0)
        self.assertEqual(total, 1)
        self.assertEqual(items[0]["code"], "ENOUGH")

    def test_recorded_filter_uses_only_tool_collected_rows(self):
        self.add_product("TRACKED")
        self.add_product("OFFICIAL_HISTORY_ONLY")
        self.add_history("TRACKED", 2, source_url=main.CITIC_DETAIL_URL)
        self.add_history("OFFICIAL_HISTORY_ONLY", 90)
        main.refresh_history_metrics()
        items, total = main.get_products(min_tracked_annualized_1m=0)
        self.assertEqual(total, 1)
        self.assertEqual(items[0]["code"], "TRACKED")
        self.assertEqual(items[0]["tracked_1m_observation_count"], 2)


if __name__ == "__main__":
    unittest.main()
