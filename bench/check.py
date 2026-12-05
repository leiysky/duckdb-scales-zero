"""Check forced execution on exactly the same snapshot as standalone DuckDB."""

import argparse
import json
import math
import shutil
import time
from pathlib import Path

from distduck.planner import Planner
from distduck.runtime import Workers, engine, execute
from distduck.storage import bind_snapshot, files_sql, snapshot


def compare(expected, actual):
    if len(expected) != len(actual):
        raise ValueError(f"rows differ: {len(expected)} vs {len(actual)}")
    worst = 0.0
    for i, (a, b) in enumerate(zip(expected, actual)):
        if len(a) != len(b):
            raise ValueError("width differs")
        for j, (x, y) in enumerate(zip(a, b)):
            if x == y:
                continue
            if (
                isinstance(x, float)
                and isinstance(y, float)
                and math.isclose(x, y, abs_tol=1e-9, rel_tol=1e-10)
            ):
                worst = max(worst, abs(x - y))
                continue
            raise ValueError(f"row {i} column {j}: {x!r} vs {y!r}")
    return worst


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("snapshot", type=Path)
    ap.add_argument("queries", type=Path)
    ap.add_argument("out", type=Path)
    ap.add_argument("--workers", type=int, nargs="+", default=[1, 2, 4])
    ap.add_argument("--query", nargs="+")
    ap.add_argument("--threads", type=int, default=8)
    ap.add_argument("--memory-mb", type=int, default=4096)
    ap.add_argument("--blocks", type=int, default=1)
    ap.add_argument("--fault", choices=["before_data", "before_commit", "lost_ack"])
    a = ap.parse_args()
    a.out.mkdir(parents=True, exist_ok=True)
    statements = json.loads(a.queries.read_text())
    db = engine(a.threads, a.memory_mb, a.out / "scratch")
    tables = snapshot(db, a.snapshot)
    bind_snapshot(db, tables)
    for block in range(a.blocks):
        for w in a.workers if block % 2 == 0 else list(reversed(a.workers)):
            pool = Workers(w, a.threads, a.memory_mb, a.out)
            try:
                for name in a.query or sorted(statements):
                    sql = statements[name]
                    start = time.monotonic()
                    expected = db.execute(sql).fetchall()
                    base = time.monotonic() - start
                    expected_types = [(d[0], str(d[1])) for d in db.description]
                    start = time.monotonic()
                    plan = Planner(db, tables, w).compile(sql)
                    planned = time.monotonic()
                    folder = a.out / f"{name}-w{w}-b{block}"
                    report = execute(
                        plan, pool, folder, fault=(0, 0, a.fault) if a.fault else None
                    )
                    actual = db.execute(
                        "FROM " + files_sql(report["files"], report["schema"])
                    ).fetchall()
                    physical_types = [(d[0], str(d[1])) for d in db.description]
                    if physical_types != expected_types:
                        raise ValueError(
                            f"{name} wire schema {physical_types} vs {expected_types}"
                        )
                    elapsed = time.monotonic() - start
                    if expected_types != report["schema"] and expected_types != list(
                        map(tuple, report["schema"])
                    ):
                        raise ValueError(
                            f"{name} schema {expected_types} vs {report['schema']}"
                        )
                    worst = compare(expected, actual)
                    row = dict(
                        query=name,
                        workers=w,
                        block=block,
                        rows=len(actual),
                        baseline=base,
                        elapsed=elapsed,
                        planning=planned - start,
                        max_error=worst,
                        stages=len(plan["stages"]),
                        verified=True,
                    )
                    with (a.out / "checks.jsonl").open("a") as f:
                        print(json.dumps(row), file=f)
                    print(json.dumps(row), flush=True)
                    for stage in folder.glob("s=*"):
                        shutil.rmtree(stage)
            finally:
                pool.close()


if __name__ == "__main__":
    main()
