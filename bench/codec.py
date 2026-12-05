"""Measure ordered, typed answers and inspect actual exchange Parquet footers."""

import argparse
import gzip
import json
import random
import shutil
import time
from pathlib import Path

from check import compare
from paired import decode

from distduck.planner import Planner
from distduck.runtime import Workers, engine, execute
from distduck.storage import bind_snapshot, files_sql, snapshot


def footer_summary(db, tasks, final, codec):
    files = [
        entry["path"]
        for t in tasks
        if t["stage"] != final
        for bucket in t["buckets"]
        for entry in bucket
    ]
    if not files:
        return {"files": 0, "groups": 0, "layouts": []}
    # Empty Parquet objects may have a valid footer with zero column chunks.
    groups = db.execute(
        """
        SELECT count(*), min(n), max(n), sum(n), count_if(n=122880)
        FROM (SELECT DISTINCT file_name,row_group_id,row_group_num_rows AS n FROM parquet_metadata(?))
    """,
        [files],
    ).fetchone()
    layouts = db.execute(
        """
        SELECT compression, encodings, count(*) FROM parquet_metadata(?)
        GROUP BY ALL ORDER BY 1,2
    """,
        [files],
    ).fetchall()
    if any(row[0] != codec for row in layouts):
        raise ValueError(f"footer codec differs from {codec}: {layouts}")
    return dict(
        files=len(files),
        groups=groups[0],
        min_rows=groups[1],
        max_rows=groups[2],
        rows=groups[3],
        full_size_groups=groups[4],
        layouts=layouts,
    )


def main():
    p = argparse.ArgumentParser()
    for name in ("snapshot", "fixture", "out"):
        p.add_argument(name, type=Path)
    p.add_argument("--query", nargs="+", default=["Q01", "Q09", "Q18", "Q21"])
    p.add_argument("--workers", nargs="+", type=int, default=[1, 4])
    p.add_argument("--blocks", type=int, default=4)
    a = p.parse_args()
    a.out.mkdir(parents=True, exist_ok=False)
    suite = json.loads((a.fixture / "queries.json").read_text())
    for b in range(a.blocks):
        cases = [(q, w) for w in a.workers for q in a.query]
        random.Random(8910 + b).shuffle(cases)
        for q, w in cases:
            sql = suite[q]
            expected = json.loads(
                gzip.decompress((a.fixture / "oracle" / (q + ".json.gz")).read_bytes()),
                object_hook=decode,
            )
            codecs = ["SNAPPY", "UNCOMPRESSED"]
            if (int(q[1:]) + b + w) % 2:
                codecs.reverse()
            for codec in codecs:
                dest = a.out / f"{q}-{w}-{b}-{codec}"
                db = engine(8, 4096, dest / "spill")
                tables = snapshot(db, a.snapshot)
                bind_snapshot(db, tables)
                schema = [r[:2] for r in db.execute("DESCRIBE " + sql).fetchall()]
                pool = Workers(w, 8, 4096, dest)
                try:
                    pool.start_all()
                    for phase in ("first", "warm"):
                        root = dest / phase
                        start = time.monotonic()
                        plan = Planner(db, tables, w).compile(sql)
                        trace = execute(plan, pool, root, exchange_codec=codec)
                        rows = db.execute(
                            "FROM " + files_sql(trace["files"], trace["schema"])
                        ).fetchall()
                        elapsed = time.monotonic() - start
                        assert [(d[0], str(d[1])) for d in db.description] == schema
                        compare(expected, rows)
                        final = plan["stages"][-1]["id"]
                        total = sum(
                            f["bytes"]
                            for t in trace["tasks"]
                            if t["stage"] != final
                            for bucket in t["buckets"]
                            for f in bucket
                        )
                        footer = (
                            footer_summary(db, trace["tasks"], final, codec)
                            if b == 0 and phase == "warm"
                            else None
                        )
                        with (a.out / "trials.jsonl").open("a") as f:
                            print(
                                json.dumps(
                                    dict(
                                        query=q,
                                        workers=w,
                                        block=b,
                                        codec=codec,
                                        phase=phase,
                                        elapsed=elapsed,
                                        rows=len(rows),
                                        exchange_bytes=total,
                                        footer=footer,
                                        verified=True,
                                    )
                                ),
                                file=f,
                            )
                        shutil.rmtree(root)
                finally:
                    pool.close()
                    db.close()
                    shutil.rmtree(dest)
            print(q, w, b, flush=True)


if __name__ == "__main__":
    main()
