# duckdb-scales-zero

An independent, readable reference implementation of the distributed DuckDB execution model described by DuckLabs. A Python coordinator compiles a DuckDB optimized logical plan into self-contained SQL stages, runs them across independent DuckDB worker processes, and exchanges intermediate Parquet data exclusively through shared storage (local filesystem, [S1](https://github.com/leiysky/s1), or S3-compatible object stores). This project has no affiliation with or endorsement from the DuckDB Foundation or DuckDB Labs. [DuckLabs architecture article](https://ducklabs.com/news/2026/12/01/duckdb-scales)

The default launcher runs worker processes on the coordinator machine. For multi-host execution, start a worker daemon on each host against a shared object store. [Architecture guide](docs/architecture.md) · [Run network workers](docs/network-workers.md)

## Quick start

Requires Python 3.11+ and [uv](https://docs.astral.sh/uv/getting-started/installation/). DuckDB is pinned to `2.0.1` because the coordinator relies on that version's `EXPLAIN (SQL)` exporter and parser.

```sh
uv sync --locked
uv run python bench/make_inputs.py runs/sf01 --sf 0.1

# Inspect the compiled distributed stage DAG without launching workers
uv run distduck runs/sf01/snapshot runs/sf01/statements/parquet/Q03.sql \
  --workers 4 --explain

# Run a distributed query and render an aligned table
uv run distduck runs/sf01/snapshot runs/sf01/statements/parquet/Q01.sql runs/q01 \
  --workers 2 --threads 4 --memory-mb 1024 --format table --overwrite

# Or run inline SQL directly with -c
uv run distduck runs/sf01/snapshot runs/inline \
  -c "SELECT l_returnflag, COUNT(*) AS cnt, SUM(l_extendedprice) AS rev
      FROM lineitem GROUP BY l_returnflag ORDER BY l_returnflag" \
  --workers 2 --threads 4 --memory-mb 1024 --format table --overwrite
```

For larger local benchmarks, generate `--sf 1` or `--sf 10`. Pass `--explain-sql` to print each stage's generated DuckDB SQL, or `--explain-mermaid` to emit a Mermaid flowchart.

### Speculative race mode

In `--mode race`, the local DuckDB process starts immediately; if it has not finished after `--delay` seconds, the coordinator launches the distributed plan in parallel. Whichever leg publishes `result.json` first wins, and the losing leg is cancelled and cleaned up:

```sh
uv run distduck runs/sf01/snapshot runs/sf01/statements/parquet/Q01.sql runs/q01-race \
  --mode race --delay 0.1 --workers 2 --threads 4 --memory-mb 1024 --overwrite
```

### Python API

```python
from distduck import explain_query, run_query

print(explain_query("runs/sf01/snapshot", "SELECT COUNT(*) FROM lineitem", workers=4))

result = run_query(
    "runs/sf01/snapshot",
    "SELECT l_returnflag, COUNT(*) AS cnt FROM lineitem GROUP BY 1 ORDER BY 1",
    workers=2,
    threads=4,
    memory_mb=1024,
)
print(result.winner, result.stages, result.rows)
```

## Bring your own Parquet tables

Place one `<table>.parquet` file per table in a source directory (or point directly at an existing `snapshot/<table>/*.parquet` directory). Keep the snapshot immutable throughout each run.

```sh
uv run python bench/prepare.py data/original runs/snapshot
uv run distduck runs/snapshot query.sql runs/my-query --task-timeout 600 --format table
```

`--threads` and `--memory-mb` specify aggregate execution budgets divided across workers. `--broadcast-mb` controls the small-table broadcast join threshold (default `8` MiB; set `0` to force hash exchanges). `--task-timeout` and `--race-timeout` default to 300 seconds.

## S3-compatible object storage

`ObjectStore` works anonymously with path-style test servers such as [S1](https://github.com/leiysky/s1) and also supports zero-dependency AWS Signature Version 4 (`AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, optional `AWS_SESSION_TOKEN`, or automatic EC2 IMDSv2 IAM instance-role credentials, plus `--s3-region` / `AWS_REGION`) for AWS S3, S3 Express One Zone, Cloudflare R2, and MinIO. Both the coordinator and DuckDB workers automatically configure temporary `s3://` secrets when credentials are present. Pass `--exchange-codec {SNAPPY,ZSTD,UNCOMPRESSED}` to tune intermediate shuffle compression and `--cleanup-remote` to delete `runs/<id>/` objects after fetching results.

Verified on **TPC-H SF1000 (1 TB / 231 GiB Parquet, 770 files)** across **16 × AWS Graviton4 (`i8g.2xlarge`, 128 vCPU, 1 TiB RAM)** over plain S3 Standard: **22 / 22 queries exact**, `879.24s` total (`29.82s` median, `13.71 GiB` max task RSS, `3.28×` 4→16 node speedup on Q01). See [SF1000 cloud benchmarks & deployment guide](docs/benchmarks.md#cloud-validation-tpc-h-sf1000-1-tb-on-16-aws-graviton4--s3-standard).

## How the implementation relates to the article

| Origin | Behavior |
| --- | --- |
| Described in the article | A coordinator divides an optimized logical plan into stages. Workers plan self-contained SQL locally, execute with multiple threads, and exchange intermediate Parquet files through shared storage. |
| Described in the article | Grouped aggregations emit partial states and hash-partition into buckets. A local query races a delayed distributed plan. Failed tasks retry and the first atomic commit wins. |
| Our choice | The coordinator uses DuckDB 2.0.1 `EXPLAIN (SQL)` and `json_serialize_sql` to build worker statements, scheduling ready tasks by estimated input bytes. |
| Our choice | Supports two-stage partial aggregates (including `FILTER`, `bool_*`, `bit_*`, `any_value`), size-aware broadcast joins and co-partitioned equijoins, parallel `WINDOW (PARTITION BY ...)`, distributed Top-K pushdown (`ORDER BY ... LIMIT`), `SELECT DISTINCT` / `DISTINCT ON`, and set operations (`UNION [ALL]`, `INTERSECT [ALL]`, `EXCEPT [ALL]`). |
| Our choice | Local manifests use atomic hard links (`os.link`); remote object-store manifests use conditional `PUT` (`If-None-Match: *`) with stdlib-only AWS SigV4 signing and retry on transient `429`/`5xx` errors. |

## Limitations

- **Deployment.** Network workers have been verified on loopback, across macOS/Linux hosts, and on a 16-node AWS EC2 + S3 Standard cluster at TPC-H SF1000 (1 TB); cloud cluster tests remain outside the automated GitHub Actions CI matrix.
- **Inputs and SQL.** Accepts one read-only `SELECT` over a frozen Parquet snapshot. DuckLake/Iceberg catalogs, DDL/DML writes, and `ROLLUP`/`CUBE` CTEs carrying DuckDB `AGGREGATE_STATE` across Parquet boundaries are outside the supported scope.
- **Unpartitioned windows & skew.** Window functions with a shared `PARTITION BY` execute in parallel across workers; unpartitioned or disjoint-partition windows still gather to one lane. Under extreme hash-key skew, one hot bucket can dominate stage wall time.

## Testing, benchmarks, and license

```sh
uv run python -m unittest discover -s tests -v
uv run python bench/check.py runs/sf01/snapshot runs/sf01/queries.json runs/check --workers 2
```

See the [Architecture guide](docs/architecture.md), [Network workers guide](docs/network-workers.md), and [Benchmark guide](docs/benchmarks.md) (including [running against S1](docs/benchmarks.md#run-q1-against-s1-on-one-machine)). Benchmark workloads are derived from [TPC-H](https://www.tpc.org/tpch/) and are not official TPC-H results.

Licensed under the MIT License. [License](LICENSE) · [Third-party notices](THIRD_PARTY_NOTICES.md)
