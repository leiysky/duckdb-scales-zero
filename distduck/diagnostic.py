"""Single-worker diagnostic barriers and optional DuckDB statement I/O counters."""

import json
import resource
import shutil
import time
from contextlib import nullcontext
from tempfile import TemporaryDirectory
from urllib.request import Request, urlopen

from .storage import files_sql, integer_wire_projection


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
            # The ordinary remote arm reads selected ranges. Only the extra diagnostic
            # arm downloads complete exchange data objects to split GET and decode.
            phase = "exchange_read"
            staged = table in job.get("probe_objects", {})
            with TemporaryDirectory(dir=out) if staged else nullcontext() as temp:
                if staged:
                    objects, schema = job["probe_objects"][table]
                    paths = []
                    for i, obj in enumerate(objects):
                        path = f"{temp}/{i}.parquet"
                        start = time.monotonic()
                        request = Request(obj["path"])
                        if job.get("attempt_tag"):
                            request.add_header("x-goose-attempt", job["attempt_tag"])
                        with (
                            urlopen(request, timeout=180) as response,
                            open(path, "wb") as f,
                        ):
                            shutil.copyfileobj(response, f, 1024 * 1024)
                            size = f.tell()
                        if size != obj["bytes"]:
                            raise OSError(
                                f"short diagnostic exchange read: {size} of {obj['bytes']}"
                            )
                        timings.append(
                            dict(
                                phase="object_get",
                                wall=time.monotonic() - start,
                                bytes=size,
                            )
                        )
                        paths.append(path)
                    relation = files_sql(paths, schema)
                    phase = "exchange_local_decode"
                measure(phase, f"CREATE TEMP TABLE {table} AS SELECT * FROM {relation}")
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
