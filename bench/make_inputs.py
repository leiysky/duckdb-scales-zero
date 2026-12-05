"""Generate portable Parquet inputs, benchmark SQL and typed reference answers."""

import argparse
import datetime
import decimal
import gzip
import hashlib
import json
from pathlib import Path
from tempfile import TemporaryDirectory

import duckdb
from prepare import prepare


def write_json(path, obj):
    path.write_text(json.dumps(obj, indent=2) + "\n", encoding="utf-8")


def encode(value):
    if isinstance(value, decimal.Decimal):
        return {"decimal": str(value)}
    if isinstance(value, datetime.datetime):
        return {"datetime": value.isoformat()}
    if isinstance(value, datetime.date):
        return {"date": value.isoformat()}
    raise TypeError(f"unsupported reference value {type(value).__name__}")


def digest(data):
    return hashlib.sha256(data).hexdigest()


def generate(root, scale):
    original = root / "original"
    statements = root / "statements" / "parquet"
    answers = root / "oracle"
    for folder in (original, statements, answers):
        folder.mkdir(parents=True)
    tables = {}
    with (
        TemporaryDirectory(dir=root) as scratch,
        duckdb.connect(
            str(Path(scratch) / "generator.duckdb"), config={"threads": 1}
        ) as db,
    ):
        db.execute("INSTALL tpch")
        db.execute("LOAD tpch")
        db.execute("CALL dbgen(sf=?)", [float(scale)])
        queries = {
            f"Q{n:02}": sql
            for n, sql in db.sql("FROM tpch_queries() ORDER BY query_nr").fetchall()
        }
        # The pinned extension ships Q11's SF1 constant. Its threshold scales inversely with SF.
        q11 = queries["Q11"]
        if q11.count("0.0001000000") != 1 or q11.count("value DESC;") != 1:
            raise ValueError("unexpected Q11 in the installed tpch extension")
        threshold = format(decimal.Decimal("0.0001") / scale, ".10f")
        if decimal.Decimal(threshold) == 0:
            raise ValueError("scale factor exceeds the precision of the Q11 threshold")
        queries["Q11"] = q11.replace("0.0001000000", threshold).replace(
            "value DESC;", "value DESC, ps_partkey;"
        )
        for (name,) in db.sql("SHOW TABLES").fetchall():
            file = original / f"{name}.parquet"
            db.execute(
                f'COPY "{name}" TO ? (FORMAT parquet, COMPRESSION zstd, ROW_GROUP_SIZE 122880)',
                [str(file)],
            )
            count, groups = db.execute(
                "SELECT num_rows,num_row_groups FROM parquet_file_metadata(?)",
                [str(file)],
            ).fetchone()
            tables[name] = dict(
                file=file.name, rows=count, bytes=file.stat().st_size, row_groups=groups
            )
    hashes, receipts = {}, {}
    with duckdb.connect(config={"threads": 2}) as db:
        for name in tables:
            db.read_parquet(str(original / f"{name}.parquet")).create_view(name)
        for name, sql in queries.items():
            text = sql.encode("utf-8")
            (statements / f"{name}.sql").write_bytes(text)
            sql_hash = digest(text)
            hashes[name] = dict(sql_sha256=sql_hash, base_sql_sha256=sql_hash)
            rows = db.execute(sql).fetchall()
            payload = json.dumps(rows, default=encode, ensure_ascii=False).encode(
                "utf-8"
            )
            (answers / f"{name}.json.gz").write_bytes(gzip.compress(payload, mtime=0))
            receipts[name] = dict(
                sql_sha256=sql_hash,
                payload_sha256=digest(payload),
                rows=len(rows),
                duckdb=duckdb.__version__,
            )
        prepare(db, original, root / "snapshot")
    write_json(root / "queries.json", queries)
    write_json(
        root / "data-manifest.json",
        dict(
            scale_factor=str(scale),
            duckdb=duckdb.__version__,
            q11_threshold=threshold,
            tables=tables,
        ),
    )
    write_json(root / "statements" / "sha256.json", hashes)
    write_json(answers / "provenance.json", receipts)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("out", type=Path, help="new directory for the generated kit")
    p.add_argument("--sf", type=decimal.Decimal, default=decimal.Decimal(1))
    a = p.parse_args()
    if not a.sf.is_finite() or a.sf <= 0:
        p.error("--sf must be a finite positive number")
    if a.out.exists():
        p.error(f"output already exists: {a.out}")
    a.out.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=a.out.parent) as temp:
        root = Path(temp) / "kit"
        generate(root, a.sf)
        root.rename(a.out)
    print(f"Wrote 8 tables, 22 queries and reference answers to {a.out}")


if __name__ == "__main__":
    main()
