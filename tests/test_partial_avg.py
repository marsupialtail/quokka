"""Compare the generated two-stage aggregate with a direct DuckDB query."""
import importlib.util
from pathlib import Path
import unittest

import duckdb


# Exercise the SQL planner without importing the distributed runtime.
path = Path(__file__).resolve().parents[1] / "pyquokka" / "sql_utils.py"
spec = importlib.util.spec_from_file_location("sql_utils", path)
planner = importlib.util.module_from_spec(spec)
spec.loader.exec_module(planner)


class PartialAverageTest(unittest.TestCase):
    def setUp(self):
        self.db = duckdb.connect()
        self.addCleanup(self.db.close)
        self.db.execute("""
            CREATE TABLE samples AS
            SELECT * FROM (VALUES
                (1, 'a', 10, NULL), (1, 'a', NULL, 3), (2, 'a', 20, 9),
                (1, 'b', NULL, 4), (2, 'b', NULL, 8), (3, 'a', NULL, NULL)
            ) AS src(batch, grp, x, y)
        """)

    def compare(self, expr, where="TRUE"):
        partial, final, _ = planner.parse_multiple_aggregations(expr)
        direct = self.db.execute(f"""
            SELECT grp, {expr} FROM samples WHERE {where}
            GROUP BY grp ORDER BY grp
        """).fetchall()
        staged = self.db.execute(f"""
            SELECT grp, {final} FROM (
                SELECT grp, {partial} FROM samples WHERE {where}
                GROUP BY grp, batch
            ) GROUP BY grp ORDER BY grp
        """).fetchall()
        self.assertEqual(staged, direct)
        return staged

    def test_nulls_across_batches(self):
        rows = self.compare("AVG(x) AS m", "grp = 'a' AND batch < 3")
        self.assertEqual(rows, [('a', 15.0)])

    def test_expression(self):
        self.compare("AVG(x + 2) AS m")

    def test_case_excluding_rows(self):
        rows = self.compare("AVG(CASE WHEN x > 10 THEN x END) AS m", "x IS NOT NULL")
        self.assertEqual(rows, [('a', 20.0)])

    def test_non_null(self):
        self.compare("AVG(x) AS m", "x IS NOT NULL")

    def test_all_null(self):
        self.compare("AVG(x) AS m", "grp = 'b'")

    def test_independent_counts(self):
        self.compare("AVG(x) AS ax, AVG(y) AS ay, COUNT(*) AS n, COUNT(x) AS nx")

    def test_empty_input(self):
        partial, final, _ = planner.parse_multiple_aggregations("AVG(x) AS m")
        rows = self.db.execute(f"""
            SELECT {final} FROM (SELECT {partial} FROM samples WHERE FALSE)
        """).fetchall()
        self.assertEqual(rows, [(None,)])


if __name__ == "__main__":
    unittest.main()
