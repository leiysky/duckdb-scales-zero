"""Measure the three race delays and reference layout after forced timing finishes."""

import argparse
import gzip
import json
import random
import shutil
import time
from pathlib import Path

from check import compare
from paired import decode

from distduck.race import race
from distduck.runtime import engine
from distduck.storage import bind_snapshot, files_sql, snapshot


def main():
    ap = argparse.ArgumentParser()
    for s in ["original", "snapshot", "queries", "oracle", "out"]:
        ap.add_argument(s, type=Path)
    ap.add_argument("--threads", type=int, default=8)
    ap.add_argument("--memory-mb", type=int, default=4096)
    a = ap.parse_args()
    a.out.mkdir(parents=True, exist_ok=False)
    suite = json.loads(a.queries.read_text())
    db = engine(a.threads, a.memory_mb, a.out / "scratch")
    tables = snapshot(db, a.snapshot)
    original = {
        name: dict(
            **{k: v for k, v in t.items() if k != "files"},
            files=[str(a.original / (name + ".parquet"))],
        )
        for name, t in tables.items()
    }
    jobs = [(w, q) for w in (1, 3, 5) for q in suite]
    random.Random(7921).shuffle(jobs)
    for delay, q in jobs:
        dest = a.out / f"{q}-{delay}"
        oracle = json.loads(
            gzip.decompress((a.oracle / (q + ".json.gz")).read_bytes()),
            object_hook=decode,
        )
        sql = suite[q]
        start = time.monotonic()
        result, metrics = race(sql, tables, dest, 4, a.threads, a.memory_mb, delay)
        rows = db.execute(
            "FROM " + files_sql(result["files"], result["schema"])
        ).fetchall()
        elapsed = time.monotonic() - start
        compare(oracle, rows)
        row = dict(query=q, elapsed=elapsed, verified=True, rows=len(rows), **metrics)
        with (a.out / "race.jsonl").open("a") as f:
            print(json.dumps(row), file=f)
        shutil.rmtree(dest / result["arm"])
    for q, sql in suite.items():
        oracle = json.loads(
            gzip.decompress((a.oracle / (q + ".json.gz")).read_bytes()),
            object_hook=decode,
        )
        for b in range(4):
            for label in ("eight", "multi") if b % 2 else ("multi", "eight"):
                d = engine(a.threads, a.memory_mb, a.out / "layout-spill")
                bind_snapshot(d, original if label == "eight" else tables)
                for phase in ("first", "warm"):
                    start = time.monotonic()
                    rows = d.execute(sql).fetchall()
                    elapsed = time.monotonic() - start
                    compare(oracle, rows)
                    with (a.out / "layout.jsonl").open("a") as f:
                        print(
                            json.dumps(
                                dict(
                                    query=q,
                                    block=b,
                                    layout=label,
                                    phase=phase,
                                    elapsed=elapsed,
                                    verified=True,
                                )
                            ),
                            file=f,
                        )
                d.close()
    print("66 race results and 352 layout results verified")


if __name__ == "__main__":
    main()
