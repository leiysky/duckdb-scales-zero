"""Filesystem implementation of immutable objects and create-if-absent commits."""

import json
import os
import uuid
from pathlib import Path

from .ast import ident, literal


# DuckDB 2.0.1 SQL semantics and frozen Parquet decoding. Keep host policies local.
SESSION_OPTIONS = (
    "dialect_compatibility_mode",
    "TimeZone",
    "Calendar",
    "default_order",
    "default_null_order",
    "default_collation",
    "integer_division",
    "ieee_floating_point_ops",
    "disable_timestamptz_casts",
    "scalar_subquery_error_on_multiple_rows",
    "order_by_non_integer_literal",
    "preserve_identifier_case",
    "preserve_insertion_order",
    "binary_as_string",
    "parquet_can_have_nan",
    "enable_geoparquet_conversion",
    "ignore_unknown_crs",
    "json_geometry_format",
    "error_on_division_by_zero",
    "regex_match_operator_semantics",
    "old_implicit_casting",
    "legacy_disable_null_type",
    "lambda_syntax",
    "table_function_identifier_conversion",
    "warnings_as_errors",
)


def session_settings(db):
    projection = ", ".join("current_setting(?)" for _ in SESSION_OPTIONS)
    values = db.execute("SELECT " + projection, list(SESSION_OPTIONS)).fetchone()
    return dict(zip(SESSION_OPTIONS, values))


def apply_settings(db, settings):
    if "warnings_as_errors" in settings:
        # Compatibility settings can emit deprecation warnings during setup.
        db.execute("SET warnings_as_errors=false")
        if settings["warnings_as_errors"]:
            db.execute("SET enable_logging=true")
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


def files_sql(files, schema, *, source=False):
    if files:
        paths = ",".join(literal(f) for f in files)
        # Exchange and result objects encode typed SQL values, including arbitrary BLOBs.
        options = (
            "hive_partitioning=false"
            if source
            else "hive_partitioning=false, binary_as_string=false"
        )
        return integer_wire_projection(
            f"read_parquet([{paths}], {options})", schema, reading=True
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
                    "DESCRIBE FROM " + files_sql(files, [], source=True)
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
            + files_sql(table["files"], table["schema"], source=True)
        )
