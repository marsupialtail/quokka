import unittest
import duckdb
import polars as pl
from sqlglot import parse_one
from sqlglot.optimizer.normalize import normalize
from pyquokka.sql_utils import evaluate

class SimpleCaseTest(unittest.TestCase):
	def test_select_and_filter(self):
		frame = pl.DataFrame({"id": [0, 1, 2, 3, 4, 5], "x": [False, True, None, False, None, True], "y": [True, True, None, False, True, None], "a": [1, 2, None, 1, None, 2], "b": [1, 1, None, None, 1, 2], "s": ["a", "b", None, "a", None, "b"], "t": ["a", "a", None, None, "a", "b"]})
		con = duckdb.connect()
		con.register("data", frame.to_arrow())
		cases = [
			"CASE x WHEN y THEN 10 ELSE 20 END",
			"CASE a WHEN b THEN 10 ELSE 20 END",
			"CASE a WHEN 1 THEN 10 ELSE 20 END",
			"CASE 1 WHEN a THEN 10 ELSE 20 END",
			"CASE s WHEN t THEN 10 ELSE 20 END",
			"CASE s WHEN 'a' THEN 10 ELSE 20 END",
			"CASE WHEN x THEN 10 ELSE 20 END",
			"CASE TRUE WHEN x THEN a ELSE b END",
			"CASE x WHEN TRUE THEN a ELSE b END",
			"CASE 1 WHEN 1 THEN a ELSE b END",
			"CASE 1 WHEN 2 THEN a ELSE b END",
			"CASE a WHEN b THEN a ELSE b END",
		]
		for sql in cases:
			expected = [row[0] for row in con.execute("SELECT " + sql + " FROM data ORDER BY id").fetchall()]
			actual = frame.select(evaluate(parse_one(sql)).alias("v"))["v"].to_list()
			self.assertEqual(actual, expected, sql)
			predicate_sql = "(" + sql + ") = 10"
			expected_ids = [row[0] for row in con.execute("SELECT id FROM data WHERE " + predicate_sql + " ORDER BY id").fetchall()]
			predicate = normalize(parse_one(predicate_sql), dnf=False)
			actual_ids = frame.filter(evaluate(predicate))["id"].to_list()
			self.assertEqual(actual_ids, expected_ids, predicate_sql)
		con.close()
