import tempfile
import unittest
from pathlib import Path

import duckdb

from distduck import explain_query, run_query


def _make_dataset(root: Path):
    db = duckdb.connect()
    try:
        for name in ("fact", "dim", "dim_str", "nullable_l", "nullable_r"):
            (root / name).mkdir(parents=True, exist_ok=True)
        # Fact table: 20,000 rows split across 4 files, keys 0..19999
        for i in range(4):
            lo, hi = i * 5000, (i + 1) * 5000
            db.execute(
                f"COPY (SELECT range::BIGINT AS k, (range % 7)::INTEGER AS k2, "
                f"(range * 3)::BIGINT AS val, ('v_' || (range % 100))::VARCHAR AS tag "
                f"FROM range({lo}, {hi})) "
                f"TO '{root}/fact/part_{i}.parquet' (FORMAT parquet)"
            )
        # Dim table: 20,000 rows split across 2 files, sparse match (k % 50 == 0 -> 400 rows,
        # spanning nearly the full min..max range so Tier 0 alone cannot filter it!)
        for i in range(2):
            lo, hi = i * 10000, (i + 1) * 10000
            db.execute(
                f"COPY (SELECT range::BIGINT AS dk, (range % 7)::INTEGER AS dk2, "
                f"(range % 50 = 0) AS keep, ('k_' || range)::VARCHAR AS label "
                f"FROM range({lo}, {hi})) "
                f"TO '{root}/dim/part_{i}.parquet' (FORMAT parquet)"
            )
        # String-keyed dimension
        db.execute(
            f"COPY (SELECT ('v_' || range)::VARCHAR AS stag, range::INTEGER AS weight "
            f"FROM range(0, 100)) TO '{root}/dim_str/part_0.parquet' (FORMAT parquet)"
        )
        # Tables with NULL join keys for LEFT/RIGHT/ANTI/IS NOT DISTINCT FROM correctness checks
        db.execute(
            f"COPY (SELECT CASE WHEN range % 5 = 0 THEN NULL ELSE (range % 40)::BIGINT END AS k, "
            f"range::BIGINT AS lv FROM range(400)) "
            f"TO '{root}/nullable_l/part_0.parquet' (FORMAT parquet)"
        )
        db.execute(
            f"COPY (SELECT CASE WHEN range % 4 = 0 THEN NULL ELSE (range % 20)::BIGINT END AS k, "
            f"range::BIGINT AS rv FROM range(100)) "
            f"TO '{root}/nullable_r/part_0.parquet' (FORMAT parquet)"
        )
    finally:
        db.close()


def _shuffle_rows(trace: dict, plan: dict) -> int:
    last_sid = plan["stages"][-1]["id"]
    return sum(
        f["rows"]
        for m in trace["tasks"]
        if m["stage"] != last_sid
        for b in m["buckets"]
        for f in b
    )


class RuntimeFilterTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls._tmp = tempfile.TemporaryDirectory()
        cls.snap = Path(cls._tmp.name) / "snap"
        _make_dataset(cls.snap)
        cls.ref_db = duckdb.connect()
        for t in ("fact", "dim", "dim_str", "nullable_l", "nullable_r"):
            cls.ref_db.execute(
                f"CREATE VIEW {t} AS SELECT * FROM read_parquet('{cls.snap}/{t}/*.parquet')"
            )

    @classmethod
    def tearDownClass(cls):
        cls.ref_db.close()
        cls._tmp.cleanup()

    def _ref(self, sql: str):
        return self.ref_db.execute(sql).fetchall()

    def test_all_three_tiers_and_empty_short_circuit(self):
        # 1. Sparse selective build (400 / 20000 = 2%, spanning min=0..max=19950)
        sql = (
            "SELECT count(*) AS cnt, sum(f.val) AS s "
            "FROM fact f JOIN dim d ON f.k = d.dk "
            "WHERE d.keep"
        )
        expected = self._ref(sql)
        res_off = run_query(
            self.snap, sql, workers=2, threads=4, broadcast_mb=0, rf_mode="off"
        )
        res_mm = run_query(
            self.snap, sql, workers=2, threads=4, broadcast_mb=0, rf_mode="minmax"
        )
        res_semi = run_query(
            self.snap,
            sql,
            workers=2,
            threads=4,
            broadcast_mb=0,
            rf_mode="semi",
            aqe_broadcast_mb=0,
        )
        res_bloom = run_query(
            self.snap,
            sql,
            workers=2,
            threads=4,
            broadcast_mb=0,
            rf_mode="bloom",
            rf_bloom_words=4096,
            aqe_broadcast_mb=0,
        )
        res_auto = run_query(
            self.snap,
            sql,
            workers=2,
            threads=4,
            broadcast_mb=0,
            rf_mode="auto",
            aqe_broadcast_mb=8.0,
        )
        for name, res in (
            ("off", res_off),
            ("minmax", res_mm),
            ("semi", res_semi),
            ("bloom", res_bloom),
            ("auto", res_auto),
        ):
            self.assertEqual(res.rows, expected, f"mismatch in mode={name}")

        off_rows = _shuffle_rows(res_off.trace, res_off.plan)
        semi_rows = _shuffle_rows(res_semi.trace, res_semi.plan)
        bloom_rows = _shuffle_rows(res_bloom.trace, res_bloom.plan)
        # Tier 1 & Tier 2 must eliminate > 90% of the 20,000 probe rows before exchange.
        self.assertGreater(off_rows, 20000)
        self.assertLess(semi_rows, 1500)
        self.assertLess(bloom_rows, 2000)
        self.assertEqual(res_semi.trace["runtime_filters"][0]["tier"], "semi")
        self.assertEqual(res_bloom.trace["runtime_filters"][0]["tier"], "bloom")
        self.assertLess(res_bloom.trace["runtime_filters"][0]["bloom_pred_fpr"], 0.05)
        # Auto mode dynamically promotes tiny build side via AQE broadcast.
        self.assertTrue(
            res_auto.trace["runtime_filters"][0].get("aqe_broadcast_promoted")
        )

        # 2. Tight range build via non-join predicate (DuckDB cannot statically propagate
        #    length(d.label) <= 4 to f.k, so Tier 0 runtime min/max [0..99] does the pruning!).
        sql_range = (
            "SELECT count(*) AS cnt, sum(f.val) AS s "
            "FROM fact f JOIN dim d ON f.k = d.dk "
            "WHERE length(d.label) <= 4"
        )
        exp_range = self._ref(sql_range)
        r_off = run_query(
            self.snap, sql_range, workers=2, threads=4, broadcast_mb=0, rf_mode="off"
        )
        r_mm = run_query(
            self.snap, sql_range, workers=2, threads=4, broadcast_mb=0, rf_mode="minmax"
        )
        self.assertEqual(r_mm.rows, exp_range)
        self.assertEqual(r_mm.trace["runtime_filters"][0]["tier"], "minmax")
        self.assertLess(
            _shuffle_rows(r_mm.trace, r_mm.plan),
            _shuffle_rows(r_off.trace, r_off.plan) // 10,
        )

        # 3. Empty build side -> Tier 0 empty short-circuit emits 0 shuffle rows.
        sql_empty = (
            "SELECT count(*) AS cnt FROM fact f JOIN dim d ON f.k = d.dk WHERE d.dk < 0"
        )
        r_empty = run_query(
            self.snap, sql_empty, workers=2, threads=4, broadcast_mb=0, rf_mode="auto"
        )
        self.assertEqual(r_empty.rows, [(0,)])
        self.assertEqual(r_empty.trace["runtime_filters"][0]["tier"], "empty")

    def test_composite_and_string_keys_and_saturated_bloom_guard(self):
        sql_comp = (
            "SELECT count(*) AS cnt, sum(f.val) AS s "
            "FROM fact f JOIN dim d ON f.k = d.dk AND f.k2 = d.dk2 "
            "WHERE d.keep"
        )
        exp_comp = self._ref(sql_comp)
        for mode in ("minmax", "semi", "bloom", "auto"):
            res = run_query(
                self.snap,
                sql_comp,
                workers=2,
                threads=4,
                broadcast_mb=0,
                rf_mode=mode,
                rf_bloom_words=4096,
            )
            self.assertEqual(res.rows, exp_comp, f"composite key mismatch in {mode}")

        sql_str = (
            "SELECT count(*) AS cnt, sum(f.val + s.weight) AS total "
            "FROM fact f JOIN dim_str s ON f.tag = s.stag "
            "WHERE s.weight < 5"
        )
        exp_str = self._ref(sql_str)
        for mode in ("minmax", "semi", "bloom", "auto"):
            res = run_query(
                self.snap,
                sql_str,
                workers=2,
                threads=4,
                broadcast_mb=0,
                rf_mode=mode,
                rf_bloom_words=4096,
            )
            self.assertEqual(res.rows, exp_str, f"string key mismatch in {mode}")

        # Saturated Bloom guard: force tiny 1024-word Bloom (64K bits) with 80,000 keys
        # so fill > 0.9 and pred_fpr > 0.80 > 0.65 -> auto skips Bloom and falls back to minmax.
        big_dir = Path(self._tmp.name) / "sat_snap"
        (big_dir / "big_f").mkdir(parents=True, exist_ok=True)
        (big_dir / "big_d").mkdir(parents=True, exist_ok=True)
        self.ref_db.execute(
            f"COPY (SELECT range::BIGINT AS k FROM range(80000)) TO '{big_dir}/big_f/p0.parquet' (FORMAT parquet)"
        )
        self.ref_db.execute(
            f"COPY (SELECT range::BIGINT AS dk FROM range(80000)) TO '{big_dir}/big_d/p0.parquet' (FORMAT parquet)"
        )
        sql_sat = "SELECT count(*) AS cnt FROM big_f f JOIN big_d d ON f.k = d.dk"
        res_sat = run_query(
            big_dir,
            sql_sat,
            workers=2,
            threads=4,
            broadcast_mb=0,
            rf_mode="auto",
            rf_semi_max_rows=10,
            rf_bloom_words=1024,
            aqe_broadcast_mb=0,
        )
        self.assertEqual(res_sat.rows, [(80000,)])
        self.assertTrue(res_sat.trace["runtime_filters"][0].get("bloom_skipped"))
        self.assertEqual(res_sat.trace["runtime_filters"][0]["tier"], "minmax")

    def test_null_safety_across_join_types(self):
        queries = [
            "SELECT count(*), coalesce(sum(l.lv), 0), coalesce(sum(r.rv), 0) "
            "FROM nullable_l l INNER JOIN nullable_r r ON l.k = r.k",
            "SELECT count(*), coalesce(sum(l.lv), 0), coalesce(sum(r.rv), 0) "
            "FROM nullable_l l LEFT JOIN nullable_r r ON l.k = r.k",
            "SELECT count(*), coalesce(sum(l.lv), 0), coalesce(sum(r.rv), 0) "
            "FROM nullable_l l RIGHT JOIN nullable_r r ON l.k = r.k",
            "SELECT count(*), coalesce(sum(l.lv), 0) "
            "FROM nullable_l l WHERE EXISTS (SELECT 1 FROM nullable_r r WHERE l.k = r.k)",
            "SELECT count(*), coalesce(sum(l.lv), 0) "
            "FROM nullable_l l WHERE NOT EXISTS (SELECT 1 FROM nullable_r r WHERE l.k = r.k)",
            "SELECT count(*), coalesce(sum(l.lv), 0), coalesce(sum(r.rv), 0) "
            "FROM nullable_l l INNER JOIN nullable_r r ON l.k IS NOT DISTINCT FROM r.k",
        ]
        for idx, sql in enumerate(queries):
            expected = self._ref(sql)
            for mode in ("off", "minmax", "semi", "bloom", "auto"):
                res = run_query(
                    self.snap,
                    sql,
                    workers=2,
                    threads=4,
                    broadcast_mb=0,
                    rf_mode=mode,
                    rf_semi_max_rows=10 if mode == "auto" else 2_000_000,
                    rf_bloom_words=4096,
                )
                self.assertEqual(
                    res.rows, expected, f"query {idx} mismatch in rf_mode={mode}"
                )

    def test_explain_renders_rf_edges(self):
        sql = "SELECT count(*) FROM fact f JOIN dim d ON f.k = d.dk WHERE d.keep"
        txt = explain_query(self.snap, sql, workers=2, broadcast_mb=0, fmt="text")
        mmd = explain_query(self.snap, sql, workers=2, broadcast_mb=0, fmt="mermaid")
        self.assertIn("rf     : <-", txt)
        self.assertIn('-. "RF" .->', mmd)


if __name__ == "__main__":
    unittest.main()
