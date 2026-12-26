import duckdb
import polars as pl
from sqlglot import parse_one
from pyquokka.sql_utils import evaluate

import unittest

class InequalityNullTest(unittest.TestCase):
    def test_select_and_filter(self):
        frame = pl.DataFrame({"id": [0, 1, 2, 3, 4], "a": [1, 2, None, None, 2], "b": [1, None, 1, None, 1]})
        con = duckdb.connect()
        con.register("data", frame.to_arrow())
        cases = ["a != b", "a != 1", "1 != a", "NOT (a != 1)"]
        for sql in cases:
            expected = [row[0] for row in con.execute("SELECT " + sql + " FROM data ORDER BY id").fetchall()]
            actual = frame.select(evaluate(parse_one(sql, read="duckdb")).alias("v"))["v"].to_list()
            self.assertEqual(actual, expected, sql)
            expected_ids = [row[0] for row in con.execute("SELECT id FROM data WHERE " + sql + " ORDER BY id").fetchall()]
            actual_ids = frame.filter(evaluate(parse_one(sql, read="duckdb")))["id"].to_list()
            self.assertEqual(actual_ids, expected_ids, sql)
        self.assertIs(evaluate(parse_one("1 != 2", read="duckdb")), True)
        self.assertIs(evaluate(parse_one("1 != 1", read="duckdb")), False)
        con.close()

        frame = pl.DataFrame({"id": [0, 1, 2, 3, 4], "s": ["a", "b", None, "a", None], "t": ["a", None, "b", "b", None]})
        con = duckdb.connect()
        con.register("data", frame.to_arrow())
        cases = ["s != t", "s != 'a'", "'a' <> s", "NOT (s != 'a')", "(s != 'a') AND (t != 'b')"]
        for sql in cases:
            expected = [row[0] for row in con.execute("SELECT " + sql + " FROM data ORDER BY id").fetchall()]
            actual = frame.select(evaluate(parse_one(sql, read="duckdb")).alias("v"))["v"].to_list()
            self.assertEqual(actual, expected, sql)
            expected_ids = [row[0] for row in con.execute("SELECT id FROM data WHERE " + sql + " ORDER BY id").fetchall()]
            actual_ids = frame.filter(evaluate(parse_one(sql, read="duckdb")))["id"].to_list()
            self.assertEqual(actual_ids, expected_ids, sql)
        con.close()
