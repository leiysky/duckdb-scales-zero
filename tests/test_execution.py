import concurrent.futures
import json
import tempfile
import threading
import unittest
from multiprocessing import get_context
from pathlib import Path
from unittest.mock import patch

import duckdb

from distduck.planner import Planner
from distduck.race import race
from distduck.runtime import Workers, execute, run_attempt
from distduck.storage import bind_snapshot, files_sql, snapshot


def duplicate(job):
    db = duckdb.connect(config={"threads": 1})
    return run_attempt(db, job)


def stalled_local(pipe, stop, *args):
    stop.wait()
    pipe.send(("local", None, "cancelled"))
    pipe.close()


def failed_local(pipe, stop, *args):
    pipe.send(("local", None, "injected process failure"))
    pipe.close()


class ExecutionTest(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        table = self.root / "input" / "t"
        table.mkdir(parents=True)
        self.db = duckdb.connect(config={"threads": 2})
        self.addCleanup(self.db.close)
        for i in range(4):
            dest = table / f"{i}.parquet"
            self.db.execute(
                "COPY (SELECT i%3 AS k, NULLIF(i%5,0) AS v FROM range(?,?) s(i)) TO ?",
                [i * 9, (i + 1) * 9, str(dest)],
            )
        self.data = snapshot(self.db, self.root / "input")
        bind_snapshot(self.db, self.data)
        self.query = "SELECT k, sum(v) AS s, avg(v) AS a, count(v) AS n FROM t GROUP BY k ORDER BY k"

    def verify(self, sql, fault=None, workers=2):
        self.db.execute(sql)
        oracle = self.db.fetchall()
        types = [(d[0], str(d[1])) for d in self.db.description]
        plan = Planner(self.db, self.data, workers).compile(sql)
        pool = Workers(workers, 4, 1024, self.root)
        try:
            result = execute(
                plan,
                pool,
                self.root / (fault or "query"),
                fault=(0, 0, fault) if fault else None,
            )
        finally:
            pool.close()
        actual = self.db.execute(
            "FROM " + files_sql(result["files"], result["schema"])
        ).fetchall()
        self.assertEqual(oracle, actual)
        self.assertEqual(types, [(d[0], str(d[1])) for d in self.db.description])
        return result

    def test_string_source_and_binary_exchange(self):
        folder = self.root / "input" / "bin"
        folder.mkdir()
        for i in (0, 1):
            self.db.execute(
                "COPY (SELECT ? AS k, encode('FF') AS raw) TO ?",
                [i, str(folder / f"{i}.parquet")],
            )
        self.db.execute("SET binary_as_string=true")
        self.data = snapshot(self.db, self.root / "input")
        bind_snapshot(self.db, self.data)
        self.assertEqual(
            self.db.execute("SELECT typeof(raw) FROM bin LIMIT 1").fetchone(),
            ("VARCHAR",),
        )
        self.verify("SELECT from_hex(raw) AS b, sum(k) FROM bin GROUP BY b ORDER BY b")

    def test_worker_death(self):
        for fault in ("before_data", "before_commit", "lost_ack"):
            with self.subTest(fault=fault):
                info = self.verify(self.query, fault=fault)
                retries = [e for e in info["trace"] if e["attempt"] == 2]
                self.assertEqual(
                    [(x["stage"], x["task"]) for x in retries],
                    [] if fault == "lost_ack" else [(0, 0)],
                )
                self.assertEqual(
                    len({(m["stage"], m["task"]) for m in info["tasks"]}),
                    len(info["tasks"]),
                )

    def test_idle_worker_loss(self):
        plan = Planner(self.db, self.data, 2).compile(self.query)
        pool = Workers(2, 4, 1024, self.root)
        try:
            pool.start_all()
            for proc in pool.slots.values():
                proc.terminate()
                proc.join()
            result = execute(plan, pool, self.root / "idle-loss")
            self.assertEqual(
                self.db.execute(
                    "FROM " + files_sql(result["files"], result["schema"])
                ).fetchall(),
                self.db.execute(self.query).fetchall(),
            )
        finally:
            pool.close()

    def test_duplicate_attempt(self):
        stage = dict(id=0, keys=[], buckets=1, mode="hash", schema=[["x", "BIGINT"]])
        job = dict(
            root=str(self.root),
            stage=stage,
            task=0,
            identity="fixture",
            inputs=[],
            sql="SELECT i AS x FROM range(1000) s(i)",
        )
        with concurrent.futures.ProcessPoolExecutor(
            2, mp_context=get_context("spawn")
        ) as executor:
            responses = list(executor.map(duplicate, [job, job]))
        self.assertEqual(sum(created for _, created in responses), 1)
        self.assertEqual(responses[0][0], responses[1][0])
        self.assertEqual(len(list(self.root.glob("s=0/t=0/a=*"))), 2)

    def test_wire_limits(self):
        for typ, values in [
            ("HUGEINT", [-(2**127), 2**127 - 1, 2**53 + 1]),
            ("UHUGEINT", [0, 2**128 - 1, 2**53 + 1]),
        ]:
            pairs = ", ".join(f"(CAST('{n}' AS {typ}))" for n in values)
            job = dict(
                root=str(self.root / typ),
                stage=dict(id=0, keys=[], buckets=1, mode="hash", schema=[["n", typ]]),
                task=0,
                identity=typ,
                inputs=[],
                sql=f"SELECT * FROM (VALUES {pairs},(NULL)) v(n)",
            )
            win, _ = run_attempt(self.db, job)
            files = [r["path"] for r in win["buckets"][0]]
            actual = self.db.execute(
                "FROM " + files_sql(files, [("n", typ)])
            ).fetchall()
            self.assertEqual([*values, None], [r[0] for r in actual])
            self.assertEqual(str(self.db.description[0][1]), typ)

    def test_partition_single_source_file_by_row_group(self):
        only = str((self.root / "single.parquet").resolve())
        self.db.execute(
            "COPY (SELECT i%7 AS k, i AS v FROM range(10241) t(i)) TO ? (FORMAT parquet, ROW_GROUP_SIZE 2048)",
            [only],
        )
        groups = self.db.execute(
            "SELECT num_row_groups FROM parquet_file_metadata(?)", [only]
        ).fetchone()[0]
        self.data = {
            "t": dict(
                files=[only],
                schema=[("k", "BIGINT"), ("v", "BIGINT")],
                sizes={only: Path(only).stat().st_size},
                row_groups=groups,
            )
        }
        bind_snapshot(self.db, self.data)
        trace = self.verify(self.query, workers=4)
        inputs = [
            src for t in trace["tasks"] for src in t["inputs"] if isinstance(src, dict)
        ]
        ordered = sorted((src["first_group"], src["end_group"]) for src in inputs)
        self.assertEqual(len(ordered), 4)
        self.assertEqual(
            [i for lo, hi in ordered for i in range(lo, hi)], list(range(groups))
        )

    def test_window_sees_all_input_lanes(self):
        self.verify("SELECT row_number() OVER (ORDER BY k, v) AS n FROM t ORDER BY n")

    def test_only_one_select_is_accepted(self):
        with self.assertRaisesRegex(ValueError, "one SELECT"):
            Planner(self.db, self.data, 2).compile("SELECT 1; SELECT 2")
        with self.assertRaisesRegex(ValueError, "one SELECT"):
            Planner(self.db, self.data, 2).compile(
                "CREATE TEMP TABLE example(i INTEGER)"
            )

    def test_distinct_and_null(self):
        self.verify("SELECT k, count(DISTINCT v) AS n FROM t GROUP BY k ORDER BY k")

    def test_empty_global(self):
        self.verify("SELECT sum(v) AS s, count(*) AS n FROM t WHERE v>99")

    def test_null_safe_mark(self):
        self.verify(
            "SELECT k, v NOT IN (SELECT v FROM t WHERE k=0) AS m FROM t ORDER BY k,v"
        )

    def test_distributed_can_win_and_retire_local(self):
        for label, local in [("slow", stalled_local), ("failed", failed_local)]:
            with self.subTest(label=label), patch("distduck.race.local_leg", local):
                result, stats = race(
                    self.query,
                    self.data,
                    self.root / label,
                    2,
                    4,
                    1024,
                    delay=0 if label == "slow" else 5,
                )
                self.assertEqual(result["arm"], "distributed")
                self.assertLess(stats["distributed_start"], 5)
                self.assertEqual(
                    self.db.execute(
                        "FROM " + files_sql(result["files"], result["schema"])
                    ).fetchall(),
                    self.db.execute(self.query).fetchall(),
                )

    def test_cancel_race(self):
        stop = threading.Event()
        stop.set()
        with self.assertRaises(InterruptedError):
            race(
                self.query,
                self.data,
                self.root / "race",
                2,
                4,
                1024,
                delay=0,
                stop=stop,
            )
        self.assertEqual(
            json.loads((self.root / "race" / "result.json").read_text())["status"],
            "cancelled",
        )

    def test_no_distributed_launch_for_fast_query(self):
        result, metrics = race(
            self.query, self.data, self.root / "race", 2, 4, 1024, delay=5
        )
        self.assertEqual(result["arm"], "local")
        self.assertIsNone(metrics["distributed_start"])
        self.assertEqual(
            self.db.execute(
                "FROM " + files_sql(result["files"], result["schema"])
            ).fetchall(),
            self.db.execute(self.query).fetchall(),
        )


if __name__ == "__main__":
    unittest.main()
