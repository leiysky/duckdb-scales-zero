"""Run forced stages on a shared path-style object service, using its request counters."""

import argparse
import gzip
import json
import time
import uuid
from pathlib import Path
from urllib.request import urlopen

from check import compare
from paired import decode

from distduck.objects import ObjectStore
from distduck.planner import Planner
from distduck.runtime import Workers, engine, execute
from distduck.storage import bind_snapshot, files_sql


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("endpoint")
    ap.add_argument("bucket")
    ap.add_argument("input_prefix")
    ap.add_argument("sql", type=Path)
    ap.add_argument(
        "oracle", type=Path, help="typed JSON.gz reference answer on this snapshot"
    )
    ap.add_argument("out", type=Path)
    ap.add_argument("--workers", type=int, default=4)
    ap.add_argument("--threads", type=int, default=8)
    ap.add_argument("--memory-mb", type=int, default=4096)
    ap.add_argument(
        "--task-timeout", type=float, default=300, help="seconds per worker attempt"
    )
    args = ap.parse_args()
    args.out.mkdir(parents=True, exist_ok=False)
    store = ObjectStore(args.endpoint, args.bucket)
    db = engine(args.threads, args.memory_mb, args.out / "spill")
    db.execute("LOAD httpfs")
    tables = store.snapshot(db, args.input_prefix)
    bind_snapshot(db, tables)
    prefix = "runs/" + uuid.uuid4().hex
    remote = dict(endpoint=store.endpoint, bucket=store.bucket, prefix=prefix)

    def stats():
        with urlopen(args.endpoint.rstrip("/") + "/__stats", timeout=30) as response:
            return json.load(response)

    before = stats()
    pool = Workers(args.workers, args.threads, args.memory_mb, args.out)
    try:
        pool.start_all()
        start = time.monotonic()
        plan = Planner(db, tables, args.workers).compile(args.sql.read_text())
        data = execute(
            plan, pool, args.out / "work", remote=remote, timeout=args.task_timeout
        )
        result, _ = store.commit(
            prefix + "/result.json", {k: data[k] for k in ("files", "schema")}
        )
        rows = db.execute(
            "FROM " + files_sql(result["files"], result["schema"])
        ).fetchall()
        elapsed = time.monotonic() - start
        expected = json.loads(
            gzip.decompress(args.oracle.read_bytes()), object_hook=decode
        )
        compare(expected, rows)
        after = stats()
        (args.out / "remote.json").write_text(
            json.dumps(
                dict(
                    run=prefix,
                    elapsed=elapsed,
                    rows=len(rows),
                    before=before,
                    after=after,
                )
            )
        )
        print(json.dumps(dict(run=prefix, elapsed=elapsed, rows=len(rows))))
    finally:
        pool.close()
        # Only this command's randomly allocated run prefix can be reclaimed.
        for key, _ in store.objects(prefix + "/"):
            store.request("DELETE", key)


if __name__ == "__main__":
    main()
