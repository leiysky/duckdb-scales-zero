"""Validate exported, re-parsed optimized SQL against the original on one snapshot."""

import argparse
import hashlib
import json
from pathlib import Path

import duckdb

from distduck.ast import Syntax
from distduck.storage import bind_snapshot, snapshot


def main():
    p = argparse.ArgumentParser()
    p.add_argument("snapshot", type=Path)
    p.add_argument("queries", type=Path)
    p.add_argument("out", type=Path)
    p.add_argument("--query", nargs="+", default=["Q16", "Q21"])
    args = p.parse_args()
    args.out.mkdir(parents=True, exist_ok=True)
    db = duckdb.connect()
    bind_snapshot(db, snapshot(db, args.snapshot))
    syntax = Syntax(db)
    records = []
    for name in args.query:
        original = json.loads(args.queries.read_text())[name]
        exported = syntax.bound_sql(original)
        db.execute(original)
        schema, expected = db.description, db.fetchall()
        db.execute(exported)
        actual = db.fetchall()
        if db.description != schema or expected != actual:
            raise AssertionError(f"{name} rebound result mismatch")
        (args.out / f"{name}.sql").write_text(exported)
        records.append(
            dict(
                query=name,
                rows=len(actual),
                exact=True,
                sha256=hashlib.sha256(exported.encode()).hexdigest(),
            )
        )
    (args.out / "rebind.json").write_text(json.dumps(records, indent=2))
    print(records)


if __name__ == "__main__":
    main()
