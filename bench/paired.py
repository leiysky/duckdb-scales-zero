"""Four counterbalanced blocks. First measures a new session, warm its second identical query."""

import argparse
import datetime
import decimal
import gzip
import json
import random
import shutil
import time
from pathlib import Path

from check import compare

from distduck.planner import Planner
from distduck.runtime import Workers, engine, execute
from distduck.storage import bind_snapshot, files_sql, snapshot


def decode(obj):
    if "decimal" in obj:
        return decimal.Decimal(obj["decimal"])
    if "date" in obj:
        return datetime.date.fromisoformat(obj["date"])
    if "datetime" in obj:
        return datetime.datetime.fromisoformat(obj["datetime"])
    return obj


def run_case(args, w, block, name, sql):
    oracle = json.loads(
        gzip.decompress((args.oracle / (name + ".json.gz")).read_bytes()),
        object_hook=decode,
    )
    pair = {}
    root = args.out / f"{name}-w{w}-b{block}"
    root.mkdir(exist_ok=False)
    arms = (
        ("single", "distributed")
        if (block + int(name[1:]) + w) % 2
        else ("distributed", "single")
    )
    for arm in arms:
        setup = time.monotonic()
        db = engine(args.threads, args.memory_mb, root / "spill")
        tables = snapshot(db, args.snapshot)
        bind_snapshot(db, tables)
        pool = None
        if arm == "distributed":
            pool = Workers(w, args.threads, args.memory_mb, root)
            pool.start_all()
        setup = time.monotonic() - setup
        try:
            for phase in ("first", "warm"):
                start = time.monotonic()
                if pool:
                    planner = Planner(db, tables, w)
                    plan = planner.compile(sql)
                    plan_time = time.monotonic() - start
                    dest = root / phase
                    result = execute(plan, pool, dest)
                    rows = db.execute(
                        "SELECT * FROM " + files_sql(result["files"], result["schema"])
                    ).fetchall()
                else:
                    plan_time = None
                    rows = db.execute(sql).fetchall()
                elapsed = time.monotonic() - start
                schema = [(d[0], str(d[1])) for d in db.description]
                diff = compare(oracle, rows)
                pair[arm, phase] = schema
                with (args.out / "trials.jsonl").open("a") as f:
                    print(
                        json.dumps(
                            dict(
                                query=name,
                                workers=w,
                                block=block,
                                arm=arm,
                                phase=phase,
                                rows=len(rows),
                                elapsed=elapsed,
                                setup=setup,
                                planning=plan_time,
                                max_error=diff,
                            )
                        ),
                        file=f,
                    )
                if pool:
                    for folder in dest.glob("s=*"):
                        shutil.rmtree(folder)
                    if block or phase != "warm":
                        shutil.rmtree(dest)
            if pool and block == 0:
                for ref in plan["refs"]:
                    if "files" in ref:
                        ref["files"] = []
                start = time.monotonic()
                empty = execute(plan, pool, root / "empty")
                db.execute(
                    "SELECT * FROM " + files_sql(empty["files"], empty["schema"])
                ).fetchall()
                with (args.out / "overhead.jsonl").open("a") as f:
                    print(
                        json.dumps(
                            dict(
                                query=name,
                                workers=w,
                                seconds=time.monotonic() - start,
                                stages=len(plan["stages"]),
                            )
                        ),
                        file=f,
                    )
                shutil.rmtree(root / "empty")
        finally:
            db.close()
            if pool:
                pool.close()
    if (
        pair["single", "first"] != pair["distributed", "first"]
        or pair["single", "warm"] != pair["distributed", "warm"]
    ):
        raise ValueError(f"{name} schema mismatch")
    print(f"block {block} w{w} {name} verified", flush=True)


def main():
    ap = argparse.ArgumentParser()
    for s in ["snapshot", "queries", "oracle", "out"]:
        ap.add_argument(s, type=Path)
    ap.add_argument("--workers", nargs="+", type=int, default=[1, 2, 4])
    ap.add_argument("--blocks", type=int, default=4)
    ap.add_argument("--threads", type=int, default=8)
    ap.add_argument("--memory-mb", type=int, default=4096)
    a = ap.parse_args()
    a.out.mkdir(parents=True, exist_ok=False)
    suite = json.loads(a.queries.read_text())
    for block in range(a.blocks):
        jobs = [(w, q) for w in a.workers for q in suite]
        random.Random(1061 + block).shuffle(jobs)
        for w, q in jobs:
            run_case(a, w, block, q, suite[q])


if __name__ == "__main__":
    main()
