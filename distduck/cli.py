import argparse
import json
import math
import time
from pathlib import Path
from tempfile import TemporaryDirectory

from .ast import validate_query
from .planner import Planner
from .race import race
from .runtime import Workers, engine, execute
from .storage import bind_snapshot, commit, files_sql, snapshot


def main():
    p = argparse.ArgumentParser(
        description="Run a read-only query on a frozen Parquet snapshot."
    )
    p.add_argument("snapshot", type=Path)
    p.add_argument("sql", type=Path)
    p.add_argument(
        "run", type=Path, help="new directory for manifests, plans and results"
    )
    p.add_argument("--mode", choices=["distributed", "race"], default="distributed")
    p.add_argument("--workers", type=int, default=4)
    p.add_argument("--threads", type=int, default=8)
    p.add_argument("--memory-mb", type=int, default=4096)
    p.add_argument(
        "--task-timeout",
        type=float,
        default=300,
        metavar="SECONDS",
        help="deadline for each worker attempt (default 300)",
    )
    p.add_argument(
        "--race-timeout",
        type=float,
        default=300,
        metavar="SECONDS",
        help="overall race deadline (default 300)",
    )
    p.add_argument("--delay", type=float, default=3.0)
    p.add_argument(
        "--buckets",
        type=int,
        help="hash exchange buckets; default equals number of workers",
    )
    p.add_argument("--print-rows", action="store_true")
    a = p.parse_args()
    if (
        a.workers < 1
        or a.threads < a.workers
        or a.memory_mb < a.workers
        or not all(map(math.isfinite, (a.task_timeout, a.race_timeout, a.delay)))
        or min(a.task_timeout, a.race_timeout) <= 0
        or a.delay < 0
        or (a.buckets is not None and a.buckets < 1)
    ):
        p.error("invalid worker, bucket or resource budget")
    if a.mode == "race" and a.buckets is not None:
        p.error("bucket override applies to forced distributed execution")
    stmt = a.sql.read_text().strip().removesuffix(";")
    with TemporaryDirectory() as scratch:
        db = engine(a.threads, a.memory_mb, scratch)
        validate_query(db, stmt)
        tables = snapshot(db, a.snapshot)
        bind_snapshot(db, tables)
        start = time.monotonic()
        if a.mode == "race":
            result, report = race(
                stmt,
                tables,
                a.run,
                a.workers,
                a.threads,
                a.memory_mb,
                a.delay,
                timeout=a.race_timeout,
                task_timeout=a.task_timeout,
            )
        else:
            plan = Planner(db, tables, a.workers, a.buckets).compile(stmt)
            pool = Workers(a.workers, a.threads, a.memory_mb, scratch)
            try:
                data = execute(plan, pool, a.run, timeout=a.task_timeout)
                result, _ = commit(
                    a.run / "result.json",
                    dict(
                        status="complete",
                        arm="distributed",
                        files=data["files"],
                        schema=data["schema"],
                    ),
                )
            finally:
                pool.close()
            report = dict(winner="distributed", stages=len(plan["stages"]))
        rows = db.execute(
            "SELECT * FROM " + files_sql(result["files"], result["schema"])
        ).fetchall()
        print(
            json.dumps(dict(**report, rows=len(rows), elapsed=time.monotonic() - start))
        )
        if a.print_rows:
            for row in rows:
                print(json.dumps(row, default=str))


if __name__ == "__main__":
    main()
