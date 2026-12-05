"""Create one immutable multi-file snapshot from a directory of table.parquet files."""

import argparse
import hashlib
import json
from pathlib import Path

import duckdb


def main():
    p = argparse.ArgumentParser()
    p.add_argument("source", type=Path)
    p.add_argument("dest", type=Path)
    a = p.parse_args()
    a.dest.mkdir(parents=True, exist_ok=False)
    db = duckdb.connect()
    manifest = {}
    for file in sorted(a.source.glob("*.parquet")):
        folder = a.dest / file.stem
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
                manifest[file.stem][str(f)] = hashlib.file_digest(
                    stream, "sha256"
                ).hexdigest()
        print(file.stem, len(manifest[file.stem]) - 1, flush=True)
    (a.dest / "manifest.json").write_text(json.dumps(manifest, indent=2))


if __name__ == "__main__":
    main()
