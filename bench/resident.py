"""One-worker counterfactual: replay the recorded stage order with DuckDB temporary tables."""

import argparse
import gzip
import json
import random
import shutil
import time
from pathlib import Path

from check import compare
from paired import decode

from distduck.planner import INPUT, Planner
from distduck.runtime import engine
from distduck.storage import bind_snapshot, files_sql, integer_wire_projection, snapshot


def replay(db, plan, sequence, folder):
    stages, refs = plan["stages"], plan["refs"]
    referenced = {s["id"]: {int(i) for i in INPUT.findall(s["sql"])} for s in stages}
    last_use = {
        refs[r]["stage"]: pos
        for pos, sid in enumerate(sequence)
        for r in referenced[sid]
        if "stage" in refs[r]
    }
    samples = []
    final = stages[-1]["id"]
    for pos, sid in enumerate(sequence):
        stage = stages[sid]
        assert stage["tasks"] == stage["buckets"] == 1

        def source(match):
            ref = refs[int(match[1])]
            if "stage" in ref:
                return f"__dd_resident_{ref['stage']}"
            return files_sql(ref["files"], ref["schema"], source=True)

        sql = INPUT.sub(source, stage["sql"])
        start = time.monotonic()
        if sid != final:
            # Keep the separately computed partition expression across each barrier.
            # A virtual single-bucket exchange still hashes and materializes this column.
            keys = stage["keys"]
            if keys:
                sql = f"SELECT *, hash({', '.join(keys)}) % 1 AS __dd_bucket FROM ({sql}) output"
            db.execute(f"CREATE TEMP TABLE __dd_result_{sid} AS {sql}")
            cols = "* EXCLUDE (__dd_bucket)" if keys else "*"
            db.execute(
                f"CREATE TEMP VIEW __dd_resident_{sid} AS SELECT {cols} FROM __dd_result_{sid}"
            )
        else:
            wire = integer_wire_projection("(" + sql + ")", stage["schema"])
            dest = folder / "final.parquet"
            db.execute(
                f"COPY (SELECT * FROM {wire}) TO ? (FORMAT parquet)", [str(dest)]
            )
        for dep in {refs[r]["stage"] for r in referenced[sid] if "stage" in refs[r]}:
            if last_use[dep] == pos:
                db.execute(f"DROP VIEW __dd_resident_{dep}")
                db.execute(f"DROP TABLE __dd_result_{dep}")
        spill = db.execute(
            "SELECT coalesce(sum(size),0) FROM duckdb_temporary_files()"
        ).fetchone()[0]
        samples.append(
            dict(stage=sid, elapsed=time.monotonic() - start, spill_bytes=spill)
        )
    return [str(dest)], stages[final]["schema"], samples


def main():
    p = argparse.ArgumentParser()
    for name in ("snapshot", "fixture", "traces", "out"):
        p.add_argument(name, type=Path)
    p.add_argument("--blocks", type=int, default=4)
    a = p.parse_args()
    a.out.mkdir(parents=True, exist_ok=False)
    suite = json.loads((a.fixture / "queries.json").read_text())
    for b in range(a.blocks):
        jobs = list(suite)
        random.Random(6500 + b).shuffle(jobs)
        for q in jobs:
            folder = a.out / f"{q}-{b}"
            folder.mkdir()
            planner = engine(8, 4096, folder / "planner")
            worker = engine(8, 4096, folder / "worker")
            try:
                tables = snapshot(planner, a.snapshot)
                bind_snapshot(planner, tables)
                expected = json.loads(
                    gzip.decompress(
                        (a.fixture / "oracle" / (q + ".json.gz")).read_bytes()
                    ),
                    object_hook=decode,
                )
                schema = [
                    r[:2] for r in planner.execute("DESCRIBE " + suite[q]).fetchall()
                ]
                baseline = a.traces / f"{q}-w1-b0" / "warm"
                prior = json.loads((baseline / "plan.json").read_text())
                sequence = [
                    e["stage"]
                    for e in json.loads((baseline / "trace.json").read_text())["trace"]
                ]
                assert sorted(sequence) == list(range(len(prior["stages"])))
                for phase in ("first", "warm"):
                    start = time.monotonic()
                    plan = Planner(planner, tables, 1).compile(suite[q])
                    if json.loads(json.dumps(plan)) != prior:
                        raise ValueError("plan differs from baseline")
                    files, types, samples = replay(worker, plan, sequence, folder)
                    rows = planner.execute("FROM " + files_sql(files, types)).fetchall()
                    elapsed = time.monotonic() - start
                    assert [(d[0], str(d[1])) for d in planner.description] == schema
                    compare(expected, rows)
                    Path(files[0]).unlink()
                    with (a.out / "trials.jsonl").open("a") as f:
                        print(
                            json.dumps(
                                dict(
                                    query=q,
                                    block=b,
                                    phase=phase,
                                    elapsed=elapsed,
                                    samples=samples,
                                    verified=True,
                                )
                            ),
                            file=f,
                        )
            finally:
                worker.close()
                planner.close()
            shutil.rmtree(folder)
            print(q, b, flush=True)


if __name__ == "__main__":
    main()
