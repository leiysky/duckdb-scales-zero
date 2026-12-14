"""Public Python API for duckdb-scales-zero."""

import shutil
import time
from dataclasses import dataclass
from pathlib import Path
from tempfile import TemporaryDirectory

from .ast import validate_query
from .explain import format_plan_mermaid, format_plan_text, format_table
from .objects import ObjectStore
from .planner import Planner
from .race import race
from .runtime import Workers, engine, execute
from .storage import bind_snapshot, commit, files_sql, session_settings, snapshot

__all__ = [
    "ObjectStore",
    "Planner",
    "QueryResult",
    "explain_query",
    "format_plan_mermaid",
    "format_plan_text",
    "format_table",
    "run_query",
]


@dataclass
class QueryResult:
    rows: list[tuple]
    columns: list[str]
    schema: list[tuple[str, str]]
    winner: str
    stages: int | None
    elapsed: float
    plan: dict | None = None
    trace: dict | None = None
    report: dict | None = None


def explain_query(
    snapshot_path,
    sql: str,
    *,
    workers: int = 4,
    buckets: int | None = None,
    broadcast_mb: float = 8,
    fmt: str = "text",
    show_sql: bool = False,
    threads: int = 4,
    memory_mb: int = 1024,
    remote: dict | None = None,
) -> str | dict:
    """Compile a SELECT query into a distributed stage plan without launching workers."""
    stmt = sql.strip().removesuffix(";")
    with TemporaryDirectory() as scratch:
        db = engine(threads, memory_mb, scratch)
        store = None
        secrets = []
        try:
            validate_query(db, stmt)
            if remote:
                store = ObjectStore.from_remote(remote)
                tables = store.snapshot(db, str(snapshot_path))
                secrets = store.configure_duckdb(db)
            else:
                tables = snapshot(db, snapshot_path)
            bind_snapshot(db, tables)
            plan = Planner(
                db, tables, workers, buckets=buckets, broadcast_mb=broadcast_mb
            ).compile(stmt)
        finally:
            if store and secrets:
                store.clear_duckdb(db, secrets)
            db.close()
    if fmt == "dict":
        return plan
    if fmt == "mermaid":
        return format_plan_mermaid(plan)
    if fmt == "text":
        return format_plan_text(plan, show_sql=show_sql)
    raise ValueError(f"unsupported explain format {fmt!r}")


def run_query(
    snapshot_path,
    sql: str,
    run_dir=None,
    *,
    workers: int = 2,
    threads: int = 4,
    memory_mb: int = 1024,
    mode: str = "distributed",
    delay: float = 3.0,
    buckets: int | None = None,
    broadcast_mb: float = 8,
    overwrite: bool = False,
    task_timeout: float = 300,
    race_timeout: float = 300,
    rf_mode: str = "auto",
    rf_semi_max_rows: int = 2_000_000,
    rf_bloom_words: int | None = None,
    aqe_broadcast_mb: float = 8.0,
) -> QueryResult:
    """Execute a read-only SELECT query over a frozen Parquet snapshot."""
    stmt = sql.strip().removesuffix(";")
    managed = TemporaryDirectory() if run_dir is None else None
    target_dir = Path(managed.name) / "run" if managed is not None else Path(run_dir)
    if overwrite and target_dir.exists():
        shutil.rmtree(target_dir)
    try:
        with TemporaryDirectory() as scratch:
            db = engine(threads, memory_mb, scratch)
            try:
                validate_query(db, stmt)
                tables = snapshot(db, snapshot_path)
                bind_snapshot(db, tables)
                start = time.monotonic()
                plan = None
                trace = None
                if mode == "race":
                    result, report = race(
                        stmt,
                        tables,
                        target_dir,
                        workers,
                        threads,
                        memory_mb,
                        delay,
                        timeout=race_timeout,
                        task_timeout=task_timeout,
                        settings=session_settings(db),
                    )
                    winner = report["winner"]
                    stages = None
                elif mode == "distributed":
                    plan = Planner(
                        db, tables, workers, buckets=buckets, broadcast_mb=broadcast_mb
                    ).compile(stmt)
                    pool = Workers(workers, threads, memory_mb, scratch)
                    try:
                        trace = execute(
                            plan,
                            pool,
                            target_dir,
                            timeout=task_timeout,
                            rf_mode=rf_mode,
                            rf_semi_max_rows=rf_semi_max_rows,
                            rf_bloom_words=rf_bloom_words,
                            aqe_broadcast_mb=aqe_broadcast_mb,
                        )
                        result, _ = commit(
                            target_dir / "result.json",
                            {
                                "status": "complete",
                                "arm": "distributed",
                                "files": trace["files"],
                                "schema": trace["schema"],
                            },
                        )
                    finally:
                        pool.close()
                    winner = "distributed"
                    stages = len(plan["stages"])
                    report = {"winner": winner, "stages": stages}
                else:
                    raise ValueError(f"unsupported mode {mode!r}")

                rows = db.execute(
                    "SELECT * FROM " + files_sql(result["files"], result["schema"])
                ).fetchall()
                elapsed = time.monotonic() - start
                schema = [tuple(col) for col in result["schema"]]
                return QueryResult(
                    rows=rows,
                    columns=[name for name, _ in schema],
                    schema=schema,
                    winner=winner,
                    stages=stages,
                    elapsed=elapsed,
                    plan=plan,
                    trace=trace,
                    report=report,
                )
            finally:
                db.close()
    finally:
        if managed is not None:
            managed.cleanup()
