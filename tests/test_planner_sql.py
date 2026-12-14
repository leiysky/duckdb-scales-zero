import shutil
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from distduck.planner import Planner
from distduck.runtime import Workers, engine, execute
from distduck.storage import bind_snapshot, files_sql, snapshot


class PlannerSqlCompletenessTest(unittest.TestCase):
    def setUp(self):
        self.tmp = TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.snap = self.root / "snapshot"
        self.db = engine(2, 512, self.root / "scratch")

        # Multi-file tables so 2-worker and 4-worker scans distribute across lanes.
        for table, parts in {
            "a": [
                (
                    "SELECT i % 7 AS k, i AS v, (i % 3 = 0) AS flag, i % 16 AS mask, "
                    "CASE WHEN i % 5 = 0 THEN NULL ELSE 'a_' || CAST(i % 4 AS VARCHAR) END AS tag "
                    "FROM range(0, 120) r(i)"
                ),
                (
                    "SELECT i % 7 AS k, i AS v, (i % 3 = 0) AS flag, i % 16 AS mask, "
                    "CASE WHEN i % 5 = 0 THEN NULL ELSE 'a_' || CAST(i % 4 AS VARCHAR) END AS tag "
                    "FROM range(120, 240) r(i)"
                ),
                (
                    "SELECT i % 7 AS k, i AS v, (i % 3 = 0) AS flag, i % 16 AS mask, "
                    "CASE WHEN i % 5 = 0 THEN NULL ELSE 'a_' || CAST(i % 4 AS VARCHAR) END AS tag "
                    "FROM range(240, 360) r(i)"
                ),
                (
                    "SELECT i % 7 AS k, i AS v, (i % 3 = 0) AS flag, i % 16 AS mask, "
                    "CASE WHEN i % 5 = 0 THEN NULL ELSE 'a_' || CAST(i % 4 AS VARCHAR) END AS tag "
                    "FROM range(360, 480) r(i)"
                ),
            ],
            "b": [
                (
                    "SELECT i % 7 AS k, i AS v, (i % 2 = 0) AS flag, i % 16 AS mask, "
                    "CASE WHEN i % 6 = 0 THEN NULL ELSE 'a_' || CAST(i % 4 AS VARCHAR) END AS tag "
                    "FROM range(100, 260) r(i)"
                ),
                (
                    "SELECT i % 7 AS k, i AS v, (i % 2 = 0) AS flag, i % 16 AS mask, "
                    "CASE WHEN i % 6 = 0 THEN NULL ELSE 'a_' || CAST(i % 4 AS VARCHAR) END AS tag "
                    "FROM range(260, 420) r(i)"
                ),
            ],
            "small_dim": [
                "SELECT i AS k, 'dim_' || CAST(i AS VARCHAR) AS label FROM range(0, 5) r(i)",
            ],
            "big_fact": [
                f"SELECT i % 7 AS k, i AS v, repeat('x', 40) AS pad FROM range({s}, {s + 15000}) r(i)"
                for s in (0, 15000, 30000, 45000)
            ],
        }.items():
            folder = self.snap / table
            folder.mkdir(parents=True)
            for idx, sql in enumerate(parts):
                self.db.execute(
                    f"COPY ({sql}) TO ? (FORMAT parquet)",
                    [str(folder / f"part-{idx}.parquet")],
                )

        self.tables = snapshot(self.db, self.snap)
        bind_snapshot(self.db, self.tables)
        self.run_seq = 0

    def tearDown(self):
        self.db.close()
        self.tmp.cleanup()

    def run_dist(self, sql, *, workers=3, broadcast_mb=8, ordered=True):
        self.run_seq += 1
        out_dir = self.root / f"run-{self.run_seq}"
        plan = Planner(
            self.db, self.tables, workers, broadcast_mb=broadcast_mb
        ).compile(sql)
        pool = Workers(workers, workers, workers * 128, self.root)
        try:
            data = execute(plan, pool, out_dir)
        finally:
            pool.close()
        actual = self.db.execute(
            "SELECT * FROM " + files_sql(data["files"], data["schema"])
        ).fetchall()
        expected = self.db.execute(sql).fetchall()
        if ordered:
            self.assertEqual(actual, expected)
        else:
            key = lambda row: tuple((x is None, str(x)) for x in row)
            self.assertEqual(sorted(actual, key=key), sorted(expected, key=key))
        shutil.rmtree(out_dir, ignore_errors=True)
        return plan

    def test_set_operations_union_intersect_except(self):
        queries = [
            (
                "SELECT k, tag FROM a WHERE v < 50 UNION ALL SELECT k, tag FROM b WHERE v < 150",
                False,
            ),
            (
                "SELECT k, tag FROM a UNION SELECT k, tag FROM b ORDER BY k NULLS LAST, tag NULLS LAST",
                True,
            ),
            (
                "SELECT k, v FROM a INTERSECT SELECT k, v FROM b ORDER BY k, v",
                True,
            ),
            (
                "SELECT k, tag FROM a INTERSECT ALL SELECT k, tag FROM b",
                False,
            ),
            (
                "SELECT k, v FROM a EXCEPT SELECT k, v FROM b ORDER BY k, v",
                True,
            ),
            (
                "SELECT k, tag FROM a EXCEPT ALL SELECT k, tag FROM b",
                False,
            ),
            # Mixed 1-lane literal branch UNION ALL multi-lane scan.
            (
                "SELECT 99 AS k, 'lit' AS tag UNION ALL SELECT k, tag FROM a WHERE v < 30",
                False,
            ),
        ]
        for sql, ordered in queries:
            with self.subTest(sql=sql):
                self.run_dist(sql, workers=3, ordered=ordered)

    def test_select_distinct_and_distinct_on(self):
        plan_distinct = self.run_dist(
            "SELECT DISTINCT k, tag FROM a ORDER BY k NULLS LAST, tag NULLS LAST",
            workers=3,
        )
        ops = [s["operation"] for s in plan_distinct["stages"]]
        self.assertIn("distinct exchange", ops)

        plan_distinct_on = self.run_dist(
            "SELECT DISTINCT ON (k) k, v, tag FROM a ORDER BY k ASC, v DESC",
            workers=3,
        )
        ops_on = [s["operation"] for s in plan_distinct_on["stages"]]
        self.assertIn("distinct-on exchange", ops_on)

    def test_parallel_window_with_partition_by_and_gather_fallback(self):
        # Shared PARTITION BY k must hash-exchange and execute window across buckets > 1.
        plan_par = self.run_dist(
            "SELECT k, v, "
            "ROW_NUMBER() OVER (PARTITION BY k ORDER BY v DESC) AS rn, "
            "SUM(v) OVER (PARTITION BY k) AS part_sum "
            "FROM a ORDER BY k, v",
            workers=3,
        )
        win_ex = [
            s
            for s in plan_par["stages"]
            if s["operation"] == "window partition exchange"
        ]
        self.assertTrue(win_ex, plan_par["stages"])
        self.assertEqual(win_ex[0]["buckets"], 3)
        self.assertNotIn(
            "window input gather", [s["operation"] for s in plan_par["stages"]]
        )

        # Unpartitioned global window still falls back to single-lane gather.
        plan_global = self.run_dist(
            "SELECT k, v, ROW_NUMBER() OVER (ORDER BY v ASC) AS rn FROM a ORDER BY v",
            workers=3,
        )
        self.assertIn(
            "window input gather", [s["operation"] for s in plan_global["stages"]]
        )

        # Disjoint PARTITION BY keys in the same SELECT safely fall back to gather.
        plan_disjoint = self.run_dist(
            "SELECT k, tag, v, "
            "SUM(v) OVER (PARTITION BY k) AS sk, "
            "SUM(v) OVER (PARTITION BY tag) AS st "
            "FROM a ORDER BY v",
            workers=3,
        )
        self.assertIn(
            "window input gather", [s["operation"] for s in plan_disjoint["stages"]]
        )

    def test_distributed_topk_pushdown(self):
        plan = self.run_dist(
            "SELECT k, v FROM a ORDER BY v DESC, k ASC LIMIT 7 OFFSET 3",
            workers=3,
        )
        gather = [
            s for s in plan["stages"] if s["operation"] == "global ordering and limit"
        ]
        self.assertTrue(gather, plan["stages"])
        # Each parallel lane trims to LIMIT (7 + 3) = 10 before shuffling to the gather stage.
        self.assertIn("LIMIT 10", gather[0]["sql"])

    def test_expanded_partial_aggregates_and_filter_clause(self):
        plan = self.run_dist(
            "SELECT k, "
            "SUM(v) FILTER (WHERE flag) AS sum_f, "
            "COUNT(*) FILTER (WHERE flag) AS cnt_f, "
            "AVG(v) FILTER (WHERE v > 100) AS avg_f, "
            "BOOL_AND(flag) AS b_and, "
            "BOOL_OR(flag) AS b_or, "
            "BIT_AND(mask) AS bit_a, "
            "BIT_OR(mask) AS bit_o, "
            "BIT_XOR(mask) AS bit_x "
            "FROM a GROUP BY k ORDER BY k",
            workers=3,
        )
        ops = [s["operation"] for s in plan["stages"]]
        self.assertIn("partial aggregate exchange", ops)
        self.assertNotIn("raw grouped exchange", ops)

    def test_size_aware_broadcast_join(self):
        for join_sql in [
            (
                "SELECT f.k, COUNT(*) AS c, SUM(f.v) AS s "
                "FROM big_fact f INNER JOIN small_dim d ON f.k = d.k GROUP BY f.k ORDER BY f.k"
            ),
            (
                "SELECT f.k, COUNT(*) AS c, COUNT(d.label) AS matched "
                "FROM big_fact f LEFT JOIN small_dim d ON f.k = d.k GROUP BY f.k ORDER BY f.k"
            ),
            (
                "SELECT f.k, COUNT(*) AS c "
                "FROM big_fact f WHERE EXISTS (SELECT 1 FROM small_dim d WHERE d.k = f.k) "
                "GROUP BY f.k ORDER BY f.k"
            ),
            (
                "SELECT f.k, COUNT(*) AS c "
                "FROM big_fact f WHERE NOT EXISTS (SELECT 1 FROM small_dim d WHERE d.k = f.k) "
                "GROUP BY f.k ORDER BY f.k"
            ),
        ]:
            with self.subTest(sql=join_sql):
                plan = self.run_dist(join_sql, workers=3, broadcast_mb=8)
                ops = [s["operation"] for s in plan["stages"]]
                self.assertTrue(
                    any("broadcast" in op for op in ops),
                    f"expected broadcast join, got {ops}",
                )
                self.assertFalse(
                    any("left exchange" in op for op in ops),
                    f"big fact side should not be shuffled: {ops}",
                )


if __name__ == "__main__":
    unittest.main()
