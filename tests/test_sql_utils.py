import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "pyquokka"))

import polars
import sqlglot
from sql_utils import evaluate


class TestCountAggregation(unittest.TestCase):
    def grouped(self, sql):
        df = polars.DataFrame({"g": [1, 1, 1, 2], "v": [4, None, 4, None]})
        agg = evaluate(sqlglot.parse_one(sql)).alias("n")
        # polars renamed groupby to group_by; setup.py allows both sides of the rename
        group_by = getattr(df, "group_by", None) or df.groupby
        return group_by("g").agg(agg).sort("g").rows()

    def test_count_column_skips_nulls(self):
        self.assertEqual(self.grouped("COUNT(v)"), [(1, 2), (2, 0)])

    def test_count_rows(self):
        for sql in ["COUNT(*)", "COUNT(1)", "COUNT('x')", "COUNT(TRUE)"]:
            self.assertEqual(self.grouped(sql), [(1, 3), (2, 1)], sql)

    def test_count_expression_skips_nulls(self):
        self.assertEqual(self.grouped("COUNT(v + 1)"), [(1, 2), (2, 0)])

    def test_count_inside_arithmetic(self):
        self.assertEqual(self.grouped("COUNT(v) * 2"), [(1, 4), (2, 0)])


if __name__ == "__main__":
    unittest.main()
