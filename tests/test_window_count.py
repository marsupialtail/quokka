"""Compare the local window expression evaluator with SQLite, without Ray."""
import sqlite3
import unittest
import sys
from pathlib import Path

import polars as pl
import sqlglot

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "pyquokka"))
try:
    from sql_utils import evaluate
finally:
    sys.path.pop(0)


class WindowCountTest(unittest.TestCase):
    def test_count(self):
        rows = [(1, 4), (1, None), (1, 4), (2, None), (3, 0)]
        frame = pl.DataFrame({"g": [r[0] for r in rows], "v": [r[1] for r in rows]})
        db = sqlite3.connect(":memory:")
        self.addCleanup(db.close)
        db.execute("CREATE TABLE sample(g INTEGER, v INTEGER)")
        db.executemany("INSERT INTO sample VALUES (?, ?)", rows)
        group = frame.group_by if hasattr(frame, "group_by") else frame.groupby
        for expr in ("COUNT(v)", "COUNT(v + 1)", "COUNT(*)", "COUNT(1)", "COUNT(NULL)"):
            with self.subTest(expr=expr):
                expected = db.execute(
                    f"SELECT g, {expr} FROM sample GROUP BY g ORDER BY g"
                ).fetchall()
                agg = evaluate(sqlglot.parse_one(expr)).alias("n")
                self.assertEqual(group("g").agg(agg).sort("g").rows(), expected)
                self.assertEqual(frame.head(0).select(agg).rows(), [(0,)])


if __name__ == "__main__":
    unittest.main()
