"""Filesystem implementation of immutable objects and create-if-absent commits."""

import json
import os
import uuid
from pathlib import Path

from .ast import ident, literal


# These settings affect temporal values, comparisons and implicit ORDER BY semantics.
SESSION_OPTIONS = (
    "TimeZone",
    "Calendar",
    "default_order",
    "default_null_order",
    "default_collation",
)


def session_settings(db):
    projection = ", ".join("current_setting(?)" for _ in SESSION_OPTIONS)
    values = db.execute("SELECT " + projection, list(SESSION_OPTIONS)).fetchone()
    return dict(zip(SESSION_OPTIONS, values))


def apply_settings(db, settings):
    for name in SESSION_OPTIONS:
        if name in settings:
            db.execute(f"SET {name} = ?", [settings[name]])


def commit(path, record):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name("." + uuid.uuid4().hex)
    try:
        with tmp.open("x") as f:
            json.dump(record, f)
            f.flush()
            os.fsync(f.fileno())
        try:
            os.link(tmp, path)
        except FileExistsError:
            return json.loads(path.read_text()), False
        directory = os.open(path.parent, os.O_RDONLY)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)
        return record, True
    finally:
        tmp.unlink(missing_ok=True)


def integer_wire_projection(relation, schema, reading=False):
    # Parquet has no primitive for DuckDB's full signed/unsigned 128-bit range.
    # DECIMAL(38,0) cannot represent their extremes either.
    casts = [
        f"CAST({ident(name)} AS {typ if reading else 'VARCHAR'}) AS {ident(name)}"
        for name, typ in schema
        if typ in ("HUGEINT", "UHUGEINT")
    ]
    if not casts:
        return relation
    return "(SELECT * REPLACE (" + ", ".join(casts) + ") FROM " + relation + ")"


def files_sql(files, schema):
    if files:
        paths = ",".join(literal(f) for f in files)
        return integer_wire_projection(
            f"read_parquet([{paths}], hive_partitioning=false)", schema, reading=True
        )
    columns = ", ".join(f"CAST(NULL AS {typ}) AS {ident(name)}" for name, typ in schema)
    return f"(SELECT {columns} WHERE false)"


def snapshot(db, root):
    tables = {}
    for folder in sorted(Path(root).resolve().iterdir()):
        if not folder.is_dir():
            continue
        files = sorted(str(p) for p in folder.glob("*.parquet"))
        if files:
            schema = [
                tuple(row[:2])
                for row in db.execute(
                    "DESCRIBE FROM " + files_sql(files, [])
                ).fetchall()
            ]
            tables[folder.name] = {"files": files, "schema": schema}
    if not tables:
        raise ValueError(f"no table directories containing Parquet in {root}")
    return tables


def bind_snapshot(db, tables):
    for name, table in tables.items():
        db.execute(
            f"CREATE OR REPLACE TEMP VIEW {ident(name)} AS SELECT * FROM "
            + files_sql(table["files"], table["schema"])
        )
