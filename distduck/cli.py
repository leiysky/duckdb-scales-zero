import argparse
import csv
import io
import json
import math
import shutil
import time
import uuid
from pathlib import Path
from tempfile import TemporaryDirectory

from .ast import validate_query
from .explain import format_plan_mermaid, format_plan_text, format_table
from .network import network_options, worker_factory
from .objects import ObjectStore
from .planner import Planner
from .race import race
from .runtime import engine, execute
from .storage import bind_snapshot, commit, files_sql, session_settings, snapshot


def _print_rows(columns, rows, fmt):
    if fmt == "table":
        print(format_table(columns, rows))
    elif fmt == "csv":
        buf = io.StringIO()
        writer = csv.writer(buf)
        writer.writerow(columns)
        writer.writerows(rows)
        print(buf.getvalue(), end="")
    else:
        for row in rows:
            print(json.dumps(row, default=str))


def main(argv=None):
    p = argparse.ArgumentParser(
        description="Run or explain a read-only SQL query on a frozen Parquet snapshot."
    )
    p.add_argument(
        "snapshot", help="snapshot directory, or input key prefix with --listen"
    )
    p.add_argument(
        "sql",
        nargs="?",
        type=Path,
        help="path to a .sql file (omit when passing -c/--sql)",
    )
    p.add_argument(
        "run",
        nargs="?",
        type=Path,
        help="new directory for manifests, plans and results (not needed with --explain)",
    )
    p.add_argument(
        "-c",
        "--sql",
        dest="inline_sql",
        metavar="QUERY",
        help="inline SQL SELECT statement instead of a file path",
    )
    p.add_argument(
        "--explain",
        action="store_true",
        help="compile and print the distributed stage plan without running workers",
    )
    p.add_argument(
        "--explain-sql",
        action="store_true",
        help="like --explain, and include the generated DuckDB SQL for each stage",
    )
    p.add_argument(
        "--explain-mermaid",
        action="store_true",
        help="compile and print the distributed stage DAG as a Mermaid flowchart",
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
    p.add_argument(
        "--broadcast-mb",
        type=float,
        default=8.0,
        help="broadcast join threshold in MiB (default 8; set 0 to disable)",
    )
    p.add_argument(
        "--rf-mode",
        choices=["auto", "off", "minmax", "semi", "bloom"],
        default="auto",
        help="cross-stage runtime filter mode (default auto)",
    )
    p.add_argument(
        "--rf-semi-max-rows",
        type=int,
        default=2_000_000,
        help="max build rows for exact Tier 1 semi-join pushdown in auto mode (default 2000000)",
    )
    p.add_argument(
        "--rf-bloom-words",
        type=int,
        help="override 64-bit word count for Tier 2 blocked Bloom filter (power of 2 >= 1024)",
    )
    p.add_argument(
        "--aqe-broadcast-mb",
        type=float,
        default=8.0,
        help="post-stage AQE dynamic broadcast threshold in MiB (default 8; set 0 to disable)",
    )
    p.add_argument(
        "--overwrite",
        action="store_true",
        help="remove an existing run directory before executing",
    )
    p.add_argument("--print-rows", action="store_true")
    p.add_argument(
        "--format",
        choices=["json", "table", "csv"],
        default="json",
        help="row output format when printing rows (table/csv also imply --print-rows)",
    )
    network_options(p)
    p.add_argument("--object-endpoint", help="shared path-style object service origin")
    p.add_argument("--bucket", help="shared bucket for source tables and run outputs")
    p.add_argument("--s3-region", help="AWS S3 region for SigV4-authenticated buckets")
    p.add_argument(
        "--exchange-codec",
        choices=["SNAPPY", "ZSTD", "UNCOMPRESSED"],
        help="Parquet codec for intermediate shuffle stages (default SNAPPY on remote)",
    )
    p.add_argument(
        "--cleanup-remote",
        action="store_true",
        help="delete intermediate and result objects under runs/<id>/ after printing rows",
    )
    a = p.parse_args(argv)

    # Support `distduck <snapshot> <run_dir> -c "SELECT ..."` as well as `distduck <snapshot> <sql> <run>`.
    if a.inline_sql is not None:
        if a.sql is not None and a.run is None:
            a.run, a.sql = a.sql, None
        elif a.sql is not None and a.run is not None:
            p.error("pass either a SQL file path or -c/--sql, not both")
        stmt = a.inline_sql.strip().removesuffix(";")
    else:
        if a.sql is None:
            p.error("provide a SQL file path or -c/--sql")
        stmt = a.sql.read_text().strip().removesuffix(";")

    explain_only = a.explain or a.explain_sql or a.explain_mermaid
    if not explain_only and a.run is None:
        p.error("provide a run output directory (or pass --explain)")
    if (
        a.workers < 1
        or a.threads < a.workers
        or a.memory_mb < a.workers
        or not all(
            map(
                math.isfinite,
                (a.task_timeout, a.race_timeout, a.delay, a.broadcast_mb),
            )
        )
        or min(a.task_timeout, a.race_timeout) <= 0
        or a.delay < 0
        or a.broadcast_mb < 0
        or (a.buckets is not None and a.buckets < 1)
    ):
        p.error("invalid worker, bucket or resource budget")
    if a.mode == "race" and a.buckets is not None:
        p.error("bucket override applies to forced distributed execution")

    remote = None
    store = None
    pool_factory = worker_factory(a)
    if a.listen:
        if not all((a.object_endpoint, a.bucket, a.token_file)):
            p.error("--listen requires --object-endpoint, --bucket and --token-file")
        store = ObjectStore.from_env(a.object_endpoint, a.bucket, region=a.s3_region)
        remote = {
            "endpoint": store.endpoint,
            "bucket": store.bucket,
            "prefix": "runs/" + uuid.uuid4().hex,
            "region": store.region,
        }
    elif any((a.object_endpoint, a.bucket, a.token_file, a.tls_cert, a.tls_key)):
        p.error("network worker options require --listen")

    with TemporaryDirectory() as scratch:
        db = engine(a.threads, a.memory_mb, scratch)
        secrets = []
        try:
            validate_query(db, stmt)
            tables = (
                store.snapshot(db, a.snapshot) if remote else snapshot(db, a.snapshot)
            )
            if store:
                secrets = store.configure_duckdb(db)
            bind_snapshot(db, tables)
            if explain_only:
                plan = Planner(
                    db, tables, a.workers, a.buckets, broadcast_mb=a.broadcast_mb
                ).compile(stmt)
                if a.explain_mermaid:
                    print(format_plan_mermaid(plan))
                else:
                    print(format_plan_text(plan, show_sql=a.explain_sql))
                return

            if a.overwrite and a.run.exists():
                shutil.rmtree(a.run)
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
                    remote=remote,
                    pool_factory=pool_factory,
                    settings=session_settings(db),
                )
            else:
                plan = Planner(
                    db, tables, a.workers, a.buckets, broadcast_mb=a.broadcast_mb
                ).compile(stmt)
                pool = pool_factory(a.workers, a.threads, a.memory_mb, scratch)
                try:
                    if remote:
                        pool.start_all()
                    codec = a.exchange_codec or ("SNAPPY" if remote else None)
                    data = execute(
                        plan,
                        pool,
                        a.run,
                        timeout=a.task_timeout,
                        remote=remote,
                        exchange_codec=codec,
                        rf_mode=a.rf_mode,
                        rf_semi_max_rows=a.rf_semi_max_rows,
                        rf_bloom_words=a.rf_bloom_words,
                        aqe_broadcast_mb=a.aqe_broadcast_mb,
                    )
                    publish = store.commit if remote else commit
                    target = (
                        remote["prefix"] + "/result.json"
                        if remote
                        else a.run / "result.json"
                    )
                    result, _ = publish(
                        target,
                        {
                            "status": "complete",
                            "arm": "distributed",
                            "files": data["files"],
                            "schema": data["schema"],
                        },
                    )
                finally:
                    pool.close()
                report = {"winner": "distributed", "stages": len(plan["stages"])}
            if remote and a.mode != "race":
                result["object_manifest"] = store.url(remote["prefix"] + "/result.json")
                commit(a.run / "result.json", result)
            rows = db.execute(
                "SELECT * FROM " + files_sql(result["files"], result["schema"])
            ).fetchall()
            if store and a.cleanup_remote:
                store.delete_prefix(remote["prefix"] + "/")
            summary = {
                **report,
                "rows": len(rows),
                "elapsed": time.monotonic() - start,
            }
            if a.format == "json":
                print(json.dumps(summary))
            if a.print_rows or a.format in ("table", "csv"):
                columns = [name for name, _ in result["schema"]]
                _print_rows(columns, rows, a.format)
        finally:
            if store and secrets:
                store.clear_duckdb(db, secrets)
            db.close()


if __name__ == "__main__":
    main()
