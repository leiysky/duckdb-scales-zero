"""Single-worker diagnostic barriers and optional DuckDB statement I/O counters."""

import json
import resource
import time

from .storage import integer_wire_projection


def split_copy(db, job, sql, dest, flags, out):
    timings = []
    tables = []
    profile = out / "statement.json"
    db.execute("SET enable_profiling='json'")
    db.execute("SET profiling_output=?", [str(profile)])
    db.execute("SET profiling_coverage='ALL'")

    def measure(phase, statement, params=()):
        before = resource.getrusage(resource.RUSAGE_SELF)
        start = time.monotonic()
        rows = db.execute(statement, params).fetchall()
        wall = time.monotonic() - start
        after = resource.getrusage(resource.RUSAGE_SELF)
        native = json.loads(profile.read_text())
        timings.append(
            dict(
                phase=phase,
                wall=wall,
                cpu=after.ru_utime + after.ru_stime - before.ru_utime - before.ru_stime,
                io=native["io"],
                spill_peak=native["system"].get("peak_temp_dir_size", 0),
            )
        )
        return rows

    try:
        for table, relation in job["probe_inputs"].items():
            measure(
                "exchange_read",
                f"CREATE TEMP TABLE {table} AS SELECT * FROM {relation}",
            )
            tables.append(table)
        result = "__dd_probe_result"
        measure("compute", f"CREATE TEMP TABLE {result} AS {sql}")
        tables.append(result)
        wire = integer_wire_projection(result, job["stage"]["schema"])
        rows = measure(
            "parquet_write",
            f"COPY (SELECT * FROM {wire}) TO ? (FORMAT parquet, RETURN_STATS{flags})",
            [str(dest)],
        )
        return rows, timings
    finally:
        db.execute("PRAGMA disable_profiling")
        for table in reversed(tables):
            db.execute(f"DROP TABLE {table}")
        profile.unlink(missing_ok=True)
