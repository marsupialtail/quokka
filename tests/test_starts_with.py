from sqlglot import parse_one

import unittest
import duckdb
import polars as pl
from sqlglot.dataframe.sql import functions as F
from pyquokka.expression import Expression
from pyquokka.sql_utils import evaluate

class StartsWithTest(unittest.TestCase):
	def test_literal_prefixes(self):
		values = ["a_b", "axb", "a%b", "ab", "", None, "éclair", "'x", "\\x"]
		prefixes = ["a_", "a%", "", "é", "'", "\\"]
		frame = pl.DataFrame({"value": values, "idx": list(range(len(values)))})
		con = duckdb.connect()
		con.register("input_data", frame.to_arrow())
		for prefix in prefixes:
			with self.subTest(prefix=prefix):
				expected = [v.startswith(prefix) if v is not None else None for v in values]
				qexpr = Expression(F.col("value")).str.starts_with(prefix)
				sql = qexpr.sql()
				actual = [r[0] for r in con.execute(f"SELECT {sql} FROM input_data ORDER BY idx").fetchall()]
				self.assertEqual(actual, expected)
				parsed = parse_one(sql, read="duckdb")
				polars_actual = frame.select(evaluate(parsed).alias("answer"))["answer"].to_list()
				self.assertEqual(polars_actual, expected)
		con.close()

class EqualityTest(unittest.TestCase):
    def test_equality_nulls(self):
        frame = pl.DataFrame({"a": ["x", "x", None, None],
                              "b": ["x", None, "x", None]})
        cases = [
            ("a = b", [True, None, None, None]),
            ("a = 'x'", [True, True, None, None]),
            ("'x' = b", [True, None, True, None]),
            ("NOT (a = 'x')", [False, False, None, None]),
            ("a = 'z'", [False, False, None, None]),
        ]
        for sql, expected in cases:
            result = evaluate(parse_one(sql, read="duckdb"))
            actual = frame.select(result.alias("answer"))["answer"].to_list()
            self.assertEqual(actual, expected, sql)

class NestedPrefixTest(unittest.TestCase):
    def test_nested_prefix(self):
        frame = pl.DataFrame({"value": ["xa_b", "xaxb", "x", None], "idx": [0, 1, 2, 3]})
        expr = Expression(F.col("value").substr(2, 3)).str.starts_with("a_")
        sql = expr.sql()
        con = duckdb.connect()
        con.register("input_data", frame.to_arrow())
        rows = con.execute(f"SELECT {sql} FROM input_data ORDER BY idx").fetchall()
        expected = [True, False, False, None]
        self.assertEqual([r[0] for r in rows], expected)
        parsed = parse_one(sql, read="duckdb")
        actual = frame.select(evaluate(parsed).alias("answer"))["answer"].to_list()
        self.assertEqual(actual, expected)
        con.close()

class NumericEqualityTest(unittest.TestCase):
    def test_numeric_and_scalar_filters(self):
        frame = pl.DataFrame({"a": [1, 2, None], "b": [1, 1, 1]})
        result = evaluate(parse_one("a = b", read="duckdb"))
        self.assertEqual(frame.select(result.alias("v"))["v"].to_list(), [True, False, None])
        for sql, expected in [("a = 1", [1]), ("1 = 1", [1, 2, None]), ("1 = 2", [])]:
            self.assertEqual(frame.filter(evaluate(parse_one(sql)))["a"].to_list(), expected)
    def test_scalar_equality_return_type(self):
        self.assertIs(evaluate(parse_one("1 = 1", read="duckdb")), True)
        self.assertIs(evaluate(parse_one("1 = 2", read="duckdb")), False)
if __name__ == "__main__":
	unittest.main()
