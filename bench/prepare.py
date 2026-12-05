"""Create one immutable multi-file snapshot from a directory of table.parquet files."""

import argparse
import hashlib
import json
from pathlib import Path

import duckdb


def prepare(db, source, dest):
    files = sorted(source.glob("*.parquet"))
    if not files:
        raise ValueError(f"no Parquet source tables in {source}")
    dest.mkdir(parents=True, exist_ok=False)
    manifest = {}
    for file in files:
        folder = dest / file.stem
        db.execute(
            "COPY (SELECT * FROM read_parquet(?)) TO ? (FORMAT parquet, COMPRESSION zstd, ROW_GROUPS_PER_FILE 4)",
            [str(file), str(folder)],
        )
        src = db.sql("SELECT * FROM read_parquet(?)", params=[str(file)])
        dst = db.sql(
            "SELECT * FROM read_parquet(?)", params=[str(folder / "*.parquet")]
        )
        if src.columns != dst.columns or src.types != dst.types:
            raise ValueError(file)
        # An exact multiset check handles duplicates and NULLs in both directions.
        difference = db.sql(
            "SELECT * FROM ((FROM src EXCEPT ALL FROM dst) UNION ALL (FROM dst EXCEPT ALL FROM src)) LIMIT 1"
        ).fetchall()
        if difference:
            raise ValueError(file)
        manifest[file.stem] = {}
        for f in [file, *sorted(folder.glob("*.parquet"))]:
            with f.open("rb") as stream:
                manifest[file.stem][
                    file.name if f == file else str(f.relative_to(dest))
                ] = hashlib.file_digest(stream, "sha256").hexdigest()
        print(file.stem, len(manifest[file.stem]) - 1, flush=True)
    (dest / "manifest.json").write_text(json.dumps(manifest, indent=2))


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("source", type=Path)
    p.add_argument("dest", type=Path)
    a = p.parse_args()
    with duckdb.connect() as db:
        prepare(db, a.source, a.dest)


if __name__ == "__main__":
    main()
