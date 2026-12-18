"""Run with python -m unittest discover -s tests -p test_parquet_predicates.py."""

import importlib.util
from datetime import datetime
from pathlib import Path
import unittest

import pyarrow as pa
import pyarrow.parquet as pq
import sqlglot

# Load just the predicate helpers, without starting the distributed runtime.
path = Path(__file__).resolve().parents[1] / "pyquokka" / "sql_utils.py"
spec = importlib.util.spec_from_file_location("sql_utils", path)
sql_utils = importlib.util.module_from_spec(spec)
spec.loader.exec_module(sql_utils)


class ParquetPredicates(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        table = pa.table({
            "id": [1, 2, 3, 4],
            "price": [10, 20, 30, None],
            "status": ["paid", "pending", "paid", None],
            "paid": ["yes", "no", "yes", None],
            "ts": [datetime(2023, 1, day) for day in (1, 2, 3)] + [None],
        })
        buf = pa.BufferOutputStream()
        pq.write_table(table, buf, row_group_size=2)
        cls.data = buf.getvalue()

    def assert_rows(self, predicate, expected):
        expr = sqlglot.parse_one(predicate)
        filters, remainder = sql_utils.parquet_condition_decomp(expr)
        self.assertEqual(remainder, sqlglot.exp.TRUE)
        for condition in (filters, sql_utils.filters_to_expression(filters)):
            rows = pq.read_table(pa.BufferReader(self.data), columns=["id"], filters=condition)
            self.assertEqual(rows["id"].to_pylist(), expected)

    def test_literal_matching_another_field(self):
        # Using 'paid' as the field name would silently scan the wrong column.
        self.assert_rows("'paid' = status", [1, 3])
        self.assert_rows("'paid' <> status", [2])

    def test_comparisons_in_both_directions(self):
        for op, inverse, ids in [
            ("=", "=", [2]), ("!=", "!=", [1, 3]),
            ("<", ">", [3]), ("<=", ">=", [2, 3]),
            (">", "<", [1]), (">=", "<=", [1, 2]),
        ]:
            with self.subTest(op=op):
                self.assert_rows(f"20 {op} price", ids)
                self.assert_rows(f"price {inverse} 20", ids)

    def test_date_and_conjunction(self):
        self.assert_rows("DATE '2023-01-02' <= ts AND price < 30", [2])
        self.assert_rows("ts >= DATE '2023-01-02' AND 30 > price", [2])

    def test_column_comparison_stays_in_remainder(self):
        expr = sqlglot.parse_one("price > id")
        filters, remainder = sql_utils.parquet_condition_decomp(expr)
        self.assertEqual(filters, [])
        self.assertEqual(remainder.find(sqlglot.exp.GT), expr)
