import unittest

import duckdb
import sqlglot

from pyquokka.df import QuokkaContext
from pyquokka.logical import SourceNode


def optimize_join(how, predicate):
    # Exercise the logical plan without starting a Quokka cluster.
    context = QuokkaContext.__new__(QuokkaContext)
    context.nodes = {}
    context.latest_node_id = 0
    left = context.new_stream({}, {}, SourceNode(["id"]), ["id"])
    right = context.new_stream({}, {}, SourceNode(["id", "score"]), ["id", "score"])
    joined = left.join(right, on="id", how=how)
    sink = context.new_dataset(joined.filter_sql(predicate), joined.schema)
    context.execution_nodes = context.nodes
    context.__push_filter__(sink.source_node_id)
    nodes = context.execution_nodes
    return (
        nodes[left.source_node_id].targets[joined.source_node_id].predicate,
        nodes[right.source_node_id].targets[joined.source_node_id].predicate,
        nodes[joined.source_node_id].targets[sink.source_node_id].predicate,
    )


class JoinFilterPushdownTest(unittest.TestCase):
    def test_left_join_filters_out_both_rejected_and_unmatched_rows(self):
        left, right, post = optimize_join("left", "score > 0")
        rows = duckdb.sql(f"""
            SELECT id FROM
              (SELECT * FROM (VALUES (1), (2), (3)) t(id) WHERE {left.sql()}) l
            LEFT JOIN
              (SELECT * FROM (VALUES (1, 10), (2, -1)) t(id, score) WHERE {right.sql()}) r
            USING (id)
            WHERE {post.sql()}
            ORDER BY id
        """).fetchall()
        self.assertEqual(rows, [(1,)])

    def test_left_join_pushes_only_left_conjunct(self):
        left, right, post = optimize_join("left", "id > 1 AND score > 0")
        self.assertEqual(left, sqlglot.parse_one("id > 1"))
        self.assertEqual(right, sqlglot.exp.TRUE)
        self.assertEqual(post, sqlglot.parse_one("score > 0"))

    def test_inner_join_still_pushes_right_conjunct(self):
        left, right, post = optimize_join("inner", "score > 0")
        self.assertEqual(left, sqlglot.exp.TRUE)
        self.assertEqual(right, sqlglot.parse_one("score > 0"))
        self.assertEqual(post, sqlglot.exp.TRUE)
