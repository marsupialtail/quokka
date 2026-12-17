"""Check Quokka's Polars LIKE predicates against DuckDB."""
import importlib.util
from pathlib import Path
import unittest

import duckdb
import polars as pl
import sqlglot


# Exercise the predicate evaluator without importing the distributed runtime.
path = Path(__file__).resolve().parents[1] / "pyquokka" / "sql_utils.py"
spec = importlib.util.spec_from_file_location("sql_utils", path)
planner = importlib.util.module_from_spec(spec)
spec.loader.exec_module(planner)


class LikeFilterTest(unittest.TestCase):
    def compare(self, predicate, names):
        frame = pl.DataFrame({"name": names})
        expr = planner.evaluate(sqlglot.parse_one(predicate))
        actual = frame.select(expr.alias("matched"))["matched"].to_list()
        with duckdb.connect() as db:
            expected = [row[0] for row in db.execute(
                f"SELECT {predicate} FROM (SELECT unnest(?) AS name)", [names]
            ).fetchall()]
        self.assertEqual(actual, expected)
        return frame.filter(expr)["name"].to_list()

    def test_dot_is_literal(self):
        result = self.compare("name LIKE '%.pdf%'", ["bill.pdf", "billXpdf", "bill.PDF", None])
        self.assertEqual(result, ["bill.pdf"])

    def test_regex_syntax_is_literal(self):
        self.compare("name LIKE '%[1]%'", ["a[1]", "a1", None])
        self.compare("name LIKE '%[%'", ["[", "b"])

    def test_single_character(self):
        self.compare("name LIKE 'a_'", ["a", "ab", "a日", "a\n", "a_", "abc", None])

    def test_inner_wildcards(self):
        self.compare("name LIKE 'a%b'", ["ab", "a\nb", "axb", "zab", "aba", None])
        self.compare("name LIKE '%a.+_%%'", ["a.+b", "xabc", "a.+", "xa.+日y"])

    def test_empty_pattern(self):
        self.compare("name LIKE ''", ["", "x", None])

    def test_simple_patterns(self):
        for pattern in ("a.b", "a.%", "%.b", "%", "%%"):
            with self.subTest(pattern=pattern):
                self.compare(f"name LIKE '{pattern}'", ["a.b", "axb", "a.", ".b", "", None])

    def test_not_like(self):
        self.compare("name NOT LIKE '%.pdf%'", ["bill.pdf", "billXpdf", None])
