"""Pair standalone, ordinary one-worker, and materialization-barrier queries on one host."""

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


def write(path, record):
    with path.open("a") as f:
        print(json.dumps(record), file=f)


def run(a, block, name, sql):
    expected = json.loads(
        gzip.decompress((a.oracle / (name + ".json.gz")).read_bytes()),
        object_hook=decode,
    )
    arms = ["single", "ordinary", "split"]
    if block % 2:
        arms.reverse()
    offset = (int(name[1:]) + block // 2) % 3
    arms = arms[offset:] + arms[:offset]
    folder = a.out / f"{name}-{block}"
    folder.mkdir()
    for arm in arms:
        db = engine(8, 4096, folder / "spill")
        pool = None
        try:
            tables = snapshot(db, a.snapshot)
            bind_snapshot(db, tables)
            schema = [
                r[:2]
                for r in db.execute("DESCRIBE " + sql.rstrip().rstrip(";")).fetchall()
            ]
            if arm != "single":
                pool = Workers(1, 8, 4096, folder)
                pool.start_all()
            for phase in ("first", "warm"):
                start = time.monotonic()
                if pool:
                    plan = Planner(db, tables, 1).compile(sql)
                    planned = time.monotonic()
                    dest = folder / f"{arm}-{phase}"
                    trace = execute(plan, pool, dest, split_probe=arm == "split")
                    returned = time.monotonic()
                    rows = db.execute(
                        "FROM " + files_sql(trace["files"], trace["schema"])
                    ).fetchall()
                else:
                    rows = db.execute(sql).fetchall()
                end = time.monotonic()
                if [(d[0], str(d[1])) for d in db.description] != schema:
                    raise RuntimeError(f"wrong output types for {name}/{arm}")
                worst = compare(expected, rows)
                record = dict(
                    query=name,
                    block=block,
                    phase=phase,
                    arm=arm,
                    elapsed=end - start,
                    rows=len(rows),
                    max_error=worst,
                )
                if pool:
                    tasks = {(m["stage"], m["task"]): m for m in trace["tasks"]}
                    events = trace["trace"]
                    record.update(
                        planning=planned - start,
                        before_first=events[0]["dispatch"] - planned,
                        after_last=returned - events[-1]["ack"],
                        result_read=end - returned,
                    )
                    previous = events[0]["dispatch"]
                    for ev in events:
                        sid = ev["stage"]
                        m = tasks[sid, ev["task"]]
                        assert ev["status"] == "ok" and ev["attempt"] == 1
                        write(
                            a.out / "stages.jsonl",
                            dict(
                                query=name,
                                block=block,
                                phase=phase,
                                arm=arm,
                                stage=sid,
                                final=sid == plan["stages"][-1]["id"],
                                operation=plan["stages"][sid]["operation"],
                                ready_idle=ev["dispatch"] - previous,
                                handoff=m["started"] - ev["dispatch"],
                                worker=m["finished"] - m["started"],
                                commit_ack=ev["ack"] - m["finished"],
                                bytes=sum(
                                    f["bytes"]
                                    for bucket in m["buckets"]
                                    for f in bucket
                                ),
                                samples=m.get("samples", []),
                            ),
                        )
                        previous = ev["ack"]
                    shutil.rmtree(dest)
                write(a.out / "trials.jsonl", record)
        finally:
            if pool:
                pool.close()
            db.close()
    shutil.rmtree(folder)
    print(f"{name} block {block} matched", flush=True)


def main():
    p = argparse.ArgumentParser()
    for arg in ("snapshot", "queries", "oracle", "out"):
        p.add_argument(arg, type=Path)
    p.add_argument("--query", nargs="+")
    p.add_argument("--blocks", type=int, default=4)
    a = p.parse_args()
    a.out.mkdir(parents=True, exist_ok=False)
    suite = json.loads(a.queries.read_text())
    for block in range(a.blocks):
        queries = sorted(a.query or suite)
        random.Random(5443 + block).shuffle(queries)
        for q in queries:
            run(a, block, q, suite[q])


if __name__ == "__main__":
    main()
