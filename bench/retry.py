"""Measure a worker exit before manifest publication and after publication without its ACK."""

import argparse
import gzip
import json
import shutil
import time
from pathlib import Path

from check import compare
from paired import decode

from distduck.planner import INPUT, Planner
from distduck.runtime import Workers, engine, execute
from distduck.storage import bind_snapshot, files_sql, snapshot


def main():
    parser = argparse.ArgumentParser()
    for name in ("snapshot", "queries", "oracle", "output"):
        parser.add_argument(name, type=Path)
    parser.add_argument("--query", default="Q09")
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=False)
    sql = json.loads(args.queries.read_text())[args.query]
    expected = json.loads(
        gzip.decompress((args.oracle / (args.query + ".json.gz")).read_bytes()),
        object_hook=decode,
    )
    db = engine(8, 4096, args.output / "spill")
    tables = snapshot(db, args.snapshot)
    bind_snapshot(db, tables)
    for block in range(4):
        arms = ["control", "before_commit", "lost_ack"]
        for mode in arms[block % 3 :] + arms[: block % 3]:
            pool = Workers(4, 8, 4096, args.output)
            run = args.output / f"{block}-{mode}"
            try:
                pool.start_all()
                start = time.monotonic()
                plan = Planner(db, tables, 4).compile(sql)
                # Choose the first parallel consumer of at least one committed stage.
                stage = next(
                    s
                    for s in plan["stages"]
                    if s["tasks"] > 1
                    and any(
                        "stage" in plan["refs"][int(i)] for i in INPUT.findall(s["sql"])
                    )
                )
                fault = (stage["id"], 0, mode) if mode != "control" else None
                result = execute(plan, pool, run, fault=fault)
                actual = db.execute(
                    "FROM " + files_sql(result["files"], result["schema"])
                ).fetchall()
                elapsed = time.monotonic() - start
                compare(expected, actual)
                restarts = [
                    (e["stage"], e["task"]) for e in result["trace"] if e["attempt"] > 1
                ]
                assert restarts == (
                    [(stage["id"], 0)] if mode == "before_commit" else []
                )
                with (args.output / "retry.jsonl").open("a") as f:
                    print(
                        json.dumps(
                            dict(
                                block=block,
                                mode=mode,
                                query=args.query,
                                target=[stage["id"], 0],
                                elapsed=elapsed,
                                retries=restarts,
                                verified=True,
                                rows=len(actual),
                                orphan_bytes=result["orphan_bytes"],
                            )
                        ),
                        file=f,
                    )
            finally:
                pool.close()
            for folder in run.glob("s=*"):
                shutil.rmtree(folder)


if __name__ == "__main__":
    main()
