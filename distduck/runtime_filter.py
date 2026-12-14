"""Pure-SQL cross-stage runtime filters (Min/Max, Semi-Join hijack, Blocked Bloom) and AQE helpers."""

from __future__ import annotations

import datetime as dt
import decimal
from pathlib import Path

from .ast import ident, literal
from .storage import files_sql

RF_MODES = ("off", "minmax", "semi", "bloom", "auto")

# Types whose Parquet min/max column stats are exact and NaN-free when min_is_exact/max_is_exact='true'.
EXACT_ORDER_BASE_TYPES = {
    "TINYINT",
    "SMALLINT",
    "INTEGER",
    "BIGINT",
    "HUGEINT",
    "UTINYINT",
    "USMALLINT",
    "UINTEGER",
    "UBIGINT",
    "UHUGEINT",
    "DATE",
    "TIMESTAMP",
}

INT_TYPES = {
    "TINYINT",
    "SMALLINT",
    "INTEGER",
    "BIGINT",
    "HUGEINT",
    "UTINYINT",
    "USMALLINT",
    "UINTEGER",
    "UBIGINT",
    "UHUGEINT",
}


def is_exact_minmax_type(dtype: str) -> bool:
    upper = dtype.upper().strip()
    return upper in EXACT_ORDER_BASE_TYPES or upper.startswith("DECIMAL(")


def _parse_stat_value(raw: str, dtype: str):
    upper = dtype.upper().strip()
    if upper in INT_TYPES:
        return int(raw)
    if upper.startswith("DECIMAL("):
        return decimal.Decimal(raw)
    if upper == "DATE":
        return dt.date.fromisoformat(raw)
    if upper == "TIMESTAMP":
        return dt.datetime.fromisoformat(raw)
    raise ValueError(f"unsupported exact min/max type {dtype}")


def _format_stat_sql(value, dtype: str) -> str:
    upper = dtype.upper().strip()
    if upper in INT_TYPES:
        return f"CAST({int(value)} AS {upper})"
    if upper.startswith("DECIMAL("):
        return f"CAST({literal(str(value))} AS {upper})"
    if upper == "DATE":
        return f"DATE {literal(value.isoformat())}"
    if upper == "TIMESTAMP":
        return f"TIMESTAMP {literal(value.isoformat(sep=' '))}"
    raise ValueError(f"unsupported exact min/max type {dtype}")


def unquote_ident(col: str) -> str:
    if len(col) >= 2 and col[0] == '"' and col[-1] == '"':
        return col[1:-1].replace('""', '"')
    return col


def extract_task_key_stats(
    rows: list, producers: list[dict], schema: list[list[str]]
) -> dict[str, dict]:
    """Aggregate exact per-column min/max/non-null counts from DuckDB COPY RETURN_STATS."""
    type_by_name = {name: dtype for name, dtype in schema}
    needed_cols = {unquote_ident(k) for prod in producers for k in prod["keys"]}
    total_rows = 0
    total_bytes = 0
    col_acc: dict[str, dict] = {
        col: {
            "type": type_by_name.get(col, ""),
            "non_null": 0,
            "nulls": 0,
            "min": None,
            "max": None,
            "exact": is_exact_minmax_type(type_by_name.get(col, "")),
        }
        for col in needed_cols
    }

    for _, count, size, _, col_stats, _, _ in rows:
        total_rows += int(count)
        total_bytes += int(size)
        if not count or not isinstance(col_stats, dict):
            continue
        for col, acc in col_acc.items():
            # DuckDB RETURN_STATS keys column stats with quoted identifiers e.g. '"col"' or 'col'.
            st = col_stats.get(ident(col)) or col_stats.get(col)
            if not isinstance(st, dict):
                acc["exact"] = False
                acc["nulls"] += int(count)
                continue
            try:
                num_vals = int(st.get("num_values", count))
                nulls = int(st.get("null_count", 0))
            except (TypeError, ValueError):
                acc["exact"] = False
                acc["nulls"] += int(count)
                continue
            non_null = max(0, num_vals - nulls)
            acc["non_null"] += non_null
            acc["nulls"] += max(0, nulls)
            if non_null == 0:
                continue
            if (
                not acc["exact"]
                or str(st.get("min_is_exact", "")).lower() != "true"
                or str(st.get("max_is_exact", "")).lower() != "true"
                or st.get("min") is None
                or st.get("max") is None
            ):
                acc["exact"] = False
                continue
            try:
                lo = _parse_stat_value(str(st["min"]), acc["type"])
                hi = _parse_stat_value(str(st["max"]), acc["type"])
            except (ValueError, decimal.InvalidOperation):
                acc["exact"] = False
                continue
            if acc["min"] is None or lo < acc["min"]:
                acc["min"] = lo
            if acc["max"] is None or hi > acc["max"]:
                acc["max"] = hi

    out_cols = {}
    for col, acc in col_acc.items():
        out_cols[col] = {
            "type": acc["type"],
            "non_null": acc["non_null"],
            "nulls": acc["nulls"],
            "exact": acc["exact"] and acc["min"] is not None and acc["max"] is not None,
            "min": str(acc["min"]) if acc["min"] is not None else None,
            "max": str(acc["max"]) if acc["max"] is not None else None,
        }
    return {"rows": total_rows, "bytes": total_bytes, "columns": out_cols}


def merge_key_stats(task_manifests: list[dict], key_idents: list[str]) -> dict:
    """Merge per-task RETURN_STATS summaries across all committed tasks of a build stage."""
    total_rows = 0
    total_bytes = 0
    key_names = [unquote_ident(k) for k in key_idents]
    merged_cols: dict[str, dict] = {}
    for m in task_manifests:
        st = m.get("rf_stats")
        if not st:
            total_rows += sum(f["rows"] for b in m["buckets"] for f in b)
            total_bytes += sum(f["bytes"] for b in m["buckets"] for f in b)
            for name in key_names:
                c = merged_cols.setdefault(
                    name, {"exact": False, "non_null": 1, "nulls": 1}
                )
                c["exact"] = False
                c["nulls"] = max(1, c["nulls"])
            continue
        total_rows += int(st["rows"])
        total_bytes += int(st["bytes"])
        for name in key_names:
            cs = st["columns"].get(name)
            if cs is None:
                c = merged_cols.setdefault(
                    name, {"exact": False, "non_null": 1, "nulls": 1}
                )
                c["exact"] = False
                c["nulls"] = max(1, c["nulls"])
                continue
            dtype = cs["type"]
            acc = merged_cols.setdefault(
                name,
                {
                    "type": dtype,
                    "non_null": 0,
                    "nulls": 0,
                    "exact": is_exact_minmax_type(dtype),
                    "min": None,
                    "max": None,
                },
            )
            acc["non_null"] += int(cs["non_null"])
            acc["nulls"] += int(cs.get("nulls", 0))
            if int(cs["non_null"]) == 0:
                continue
            if not cs.get("exact") or cs.get("min") is None or cs.get("max") is None:
                acc["exact"] = False
                continue
            if acc["exact"]:
                lo = _parse_stat_value(cs["min"], dtype)
                hi = _parse_stat_value(cs["max"], dtype)
                if acc["min"] is None or lo < acc["min"]:
                    acc["min"] = lo
                if acc["max"] is None or hi > acc["max"]:
                    acc["max"] = hi

    bounds = {}
    empty = total_rows == 0
    total_nulls = 0
    for name in key_names:
        acc = merged_cols.get(name)
        if acc is not None:
            total_nulls += int(acc.get("nulls", 0))
        if acc is not None and acc["non_null"] == 0:
            empty = True
        elif (
            acc is not None
            and acc["exact"]
            and acc["min"] is not None
            and acc["max"] is not None
        ):
            bounds[name] = {
                "type": acc["type"],
                "min_sql": _format_stat_sql(acc["min"], acc["type"]),
                "max_sql": _format_stat_sql(acc["max"], acc["type"]),
                "min": str(acc["min"]),
                "max": str(acc["max"]),
            }
    return {
        "rows": total_rows,
        "bytes": total_bytes,
        "nulls": total_nulls,
        "empty": empty,
        "bounds": bounds,
    }


def _bloom_mask_expr(h_col: str) -> str:
    return (
        f"((CAST(1 AS UBIGINT) << ({h_col} & 63)) "
        f"| (CAST(1 AS UBIGINT) << (({h_col} >> 6) & 63)))"
    )


def build_worker_bloom(
    db,
    local_files: list[str],
    schema: list[list[str]],
    key_idents: list[str],
    words: int,
    dest: Path,
) -> int:
    """Build a 64-bit word blocked Bloom Parquet file from a worker's local stage output."""
    assert words > 0 and (words & (words - 1)) == 0, "bloom words must be a power of 2"
    mask_w = words - 1
    not_null = " AND ".join(f"{k} IS NOT NULL" for k in key_idents)
    hash_expr = f"hash({', '.join(key_idents)})"
    src = files_sql(local_files, schema, source=False)
    sql = (
        f"COPY ("
        f"  SELECT CAST((__h >> 12) & {mask_w} AS UINTEGER) AS w, "
        f"         bit_or({_bloom_mask_expr('__h')}) AS bits "
        f"  FROM (SELECT {hash_expr} AS __h FROM {src} WHERE {not_null}) "
        f"  GROUP BY 1 ORDER BY 1"
        f") TO ? (FORMAT parquet, COMPRESSION SNAPPY)"
    )
    db.execute(sql, [str(dest)])
    return dest.stat().st_size


def merge_bloom_files(db, bloom_paths: list[str], dest: Path, words: int) -> dict:
    """OR-merge worker Bloom Parquet files into one global file and compute fill/FPR."""
    src = files_sql(bloom_paths, [["w", "UINTEGER"], ["bits", "UBIGINT"]], source=False)
    db.execute(
        f"COPY ("
        f"  SELECT w, bit_or(bits) AS bits FROM {src} GROUP BY 1 ORDER BY 1"
        f") TO ? (FORMAT parquet, COMPRESSION SNAPPY)",
        [str(dest)],
    )
    cnt, avg_bits = db.execute(
        "SELECT count(*), coalesce(avg(bit_count(bits)), 0.0) / 64.0 "
        "FROM read_parquet(?, hive_partitioning=false)",
        [str(dest)],
    ).fetchone()
    fill = float(avg_bits) * (float(cnt) / float(words)) if words > 0 else 1.0
    pred_fpr = fill * fill
    return {
        "words": words,
        "set_words": int(cnt),
        "fill": round(fill, 4),
        "pred_fpr": round(pred_fpr, 4),
        "bytes": dest.stat().st_size,
    }


def compact_semi_keys(
    db,
    build_files: list[str],
    build_key_idents: list[str],
    build_schema: list[list[str]],
    dest: Path,
) -> int:
    """Compact & deduplicate join key columns from build Parquet files into one small file."""
    src = files_sql(build_files, build_schema, source=False)
    cols = ", ".join(f"{k} AS __dd_rfk{i}" for i, k in enumerate(build_key_idents))
    not_null = " AND ".join(f"{k} IS NOT NULL" for k in build_key_idents)
    db.execute(
        f"COPY (SELECT DISTINCT {cols} FROM {src} WHERE {not_null}) "
        f"TO ? (FORMAT parquet, COMPRESSION SNAPPY)",
        [str(dest)],
    )
    return dest.stat().st_size


def choose_bloom_words(
    explicit_words: int | None, total_source_bytes: int, remote: bool
) -> int:
    if explicit_words is not None:
        if explicit_words < 1024 or (explicit_words & (explicit_words - 1)) != 0:
            raise ValueError("rf_bloom_words must be a power of 2 >= 1024")
        return explicit_words
    if remote and total_source_bytes >= 10 * 1024**3:
        return 4_194_304  # 268M bits (32 MiB raw) for TB-scale clusters
    if total_source_bytes >= 100 * 1024**2:
        return 262_144  # 16.7M bits (2 MiB raw) for GB-scale runs
    return 65_536  # 4.2M bits (512 KiB raw) for small/local runs


def wrap_probe_sql(
    sql: str,
    probe_schema: list[list[str]],
    applied_filters: list[dict],
) -> tuple[str, bool]:
    """Wrap a probe stage's SQL with active Tier 0/1/2 runtime filters.

    Returns (wrapped_sql, empty_short_circuit).
    """
    if not applied_filters:
        return sql, False
    if any(f["tier"] == "empty" for f in applied_filters):
        return sql, True

    # 1. Push all Tier 0 min/max + NOT NULL predicates directly onto the inner probe SQL
    #    so DuckDB pushes them all the way into read_parquet() row-group pruning.
    where_preds: list[str] = []
    for f in applied_filters:
        for pk in f["probe_keys"]:
            where_preds.append(f"__dd_s.{pk} IS NOT NULL")
        for pk, b in zip(f["probe_keys"], f["bounds_list"]):
            if b is not None:
                where_preds.append(
                    f"__dd_s.{pk} >= {b['min_sql']} AND __dd_s.{pk} <= {b['max_sql']}"
                )

    cur = sql
    if where_preds:
        cur = f"SELECT __dd_s.* FROM ({cur}) AS __dd_s WHERE " + " AND ".join(
            where_preds
        )

    # 2. Apply Tier 1 Exact Semi-Join filters first (0% FPR, hijacks DuckDB native Hash Semi-Join).
    for idx, f in enumerate(applied_filters):
        if f["tier"] != "semi":
            continue
        p_alias = f"__dd_sp{idx}"
        r_alias = f"__dd_sr{idx}"
        rf_src = files_sql(f["semi_files"], f["semi_schema"], source=False)
        on_clause = " AND ".join(
            f"{p_alias}.{pk} = {r_alias}.{bk}"
            for pk, bk in zip(f["probe_keys"], f["semi_key_idents"])
        )
        cur = (
            f"SELECT {p_alias}.* FROM ({cur}) AS {p_alias} "
            f"SEMI JOIN (SELECT {', '.join(f['semi_key_idents'])} FROM {rf_src}) AS {r_alias} "
            f"ON {on_clause}"
        )

    # 3. Apply Tier 2 Pure-SQL 64-bit Blocked Bloom filters.
    for idx, f in enumerate(applied_filters):
        if f["tier"] != "bloom":
            continue
        words = int(f["bloom_words"])
        mask_w = words - 1
        rf_src = files_sql(
            [f["bloom_path"]], [["w", "UINTEGER"], ["bits", "UBIGINT"]], source=False
        )
        hash_expr = f"hash({', '.join(f'__dd_bs.{pk}' for pk in f['probe_keys'])})"
        p_cols = ", ".join(f"__dd_bp.{ident(name)}" for name, _ in probe_schema)
        cur = (
            f"SELECT {p_cols} FROM ("
            f"  SELECT __dd_bh.*, "
            f"         CAST((__dd_rfh >> 12) & {mask_w} AS UINTEGER) AS __dd_rfw, "
            f"         {_bloom_mask_expr('__dd_rfh')} AS __dd_rfm "
            f"  FROM (SELECT __dd_bs.*, {hash_expr} AS __dd_rfh FROM ({cur}) AS __dd_bs) AS __dd_bh"
            f") AS __dd_bp "
            f"JOIN {rf_src} AS __dd_rf{idx} ON __dd_rf{idx}.w = __dd_bp.__dd_rfw "
            f"WHERE (__dd_rf{idx}.bits & __dd_bp.__dd_rfm) = __dd_bp.__dd_rfm"
        )

    return cur, False
