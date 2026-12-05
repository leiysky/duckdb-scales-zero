# duckdb-scales-zero

An independent reference implementation of the distributed execution model described by DuckLabs. A Python coordinator splits a DuckDB query into stages, runs them in separate DuckDB worker processes, and exchanges intermediate results through files. This project has no affiliation with or endorsement from the DuckDB Foundation or DuckDB Labs. [DuckLabs architecture article](https://ducklabs.com/news/2026/12/01/duckdb-scales)

The default launcher starts workers on the coordinator machine. For network execution, start a worker daemon on each host and give all hosts access to the same object store. [Run network workers](docs/network-workers.md)

## Run your first query

Run the commands from the repository root with uv and a local filesystem that supports hard links. The project requires Python 3.11 or later. DuckDB is pinned to 2.0.1 because the coordinator uses that version's optimized-plan SQL exporter and parser. The following commands install the CLI, generate eight tables and 22 queries, and run a grouped aggregation on two workers. The generator installs DuckDB's `tpch` extension on first use, which requires network access or a previously installed matching extension. [Install uv](https://docs.astral.sh/uv/getting-started/installation/)

```sh
uv sync --locked
uv run python bench/make_inputs.py runs/sf1 --sf 1
uv run distduck runs/sf1/snapshot runs/sf1/statements/parquet/Q01.sql runs/q01 \
  --workers 2 --threads 4 --memory-mb 1024 --print-rows
```

The summary reports `"winner": "distributed"` and `"rows": 4`. Four rows follow, with return-flag and line-status pairs `A/F`, `N/F`, `N/O` and `R/F`. For a smaller dataset, use `--sf 0.1` and a fresh directory. Every query run also requires a fresh output directory.

To try speculation, run the same statement in a second directory. The local query starts immediately. When its delay expires, the coordinator starts the distributed plan if the local result is still pending. The first published result wins.

```sh
uv run distduck runs/sf1/snapshot runs/sf1/statements/parquet/Q01.sql runs/q01-race \
  --mode race --delay 0.1 --workers 2 --threads 4 --memory-mb 1024
uv run python -m unittest discover -s tests -v
```

## Bring your own Parquet tables

Place one `<table>.parquet` file per table in a source directory. Preparation checks schema and row multiplicities against the rewritten files, then records their SHA-256 hashes. The CLI also accepts an existing snapshot laid out as `snapshot/<table>/*.parquet`. Keep the snapshot immutable throughout each run.

```sh
uv run python bench/prepare.py data/original runs/snapshot
uv run distduck runs/snapshot query.sql runs/my-query --task-timeout 600 --print-rows
```

Use a single trusted analytic `SELECT` statement. The tested workload covers scans, filters, joins, CTEs, aggregates, sorting and limits. The compiler implements a subset of DuckDB's exported plans. Run queries with the OS and storage permissions appropriate for their inputs. `--threads` and `--memory-mb` specify aggregate execution budgets; each worker gets its share. The coordinator and OS cache use additional memory. `--task-timeout` sets the per-attempt deadline in seconds, and `--race-timeout` sets the overall speculative-query deadline. Both default to 300 seconds.

A successful run publishes `result.json`, which lists the result files and logical column types. A forced run also writes `plan.json`, `trace.json` and immutable per-task outputs. In race mode, worker outputs live under the winning path and `race.json` records launch, publication and retirement times. Plans and traces can contain SQL, input paths and storage locations. Benchmark scripts check returned rows and types before reclaiming intermediate data.

## How the implementation relates to the article

| Origin | Behavior |
| --- | --- |
| Described in the article | A coordinator divides an optimized logical plan into stages. Workers plan self-contained SQL locally, execute it with multiple threads and exchange intermediate files through shared storage. |
| Described in the article | Grouped aggregations produce partial results and hash them into buckets. A local query races a delayed distributed copy. Failed tasks can retry, and the first successful commit wins. |
| Our choice | The coordinator uses `EXPLAIN (SQL)` and DuckDB's parser to build worker statements. It schedules ready tasks by estimated input size. A downstream stage waits for all producers on each required edge. |
| Our choice | Equijoins can reuse compatible hash partitions. Some scalar or MARK joins broadcast one input. Global ordering and limits collect their inputs. Local and remote exchange use Parquet with explicit schema restoration for 128-bit integers. |
| Our choice | Local manifests use atomic hard-link creation. Shared-store manifests use conditional PUT. Task attempts have distinct output keys; a lost acknowledgement can be recovered from the committed manifest. |

## Limitations

- **Deployment.** Network workers have been checked on loopback and across a macOS host and a Linux virtual machine. Cloud cluster scaling and performance on separate physical machines remain unmeasured.
- **Inputs and SQL.** The coordinator accepts one read-only `SELECT` over a frozen Parquet snapshot. DuckLake and Iceberg table metadata and SQL writes are outside the supported scope.
- **Window functions.** The planner gathers the input into one task before evaluating a window, so it sees rows from every worker. Adding workers does not parallelize the window calculation.
- **Skew.** A hash exchange sends equal keys to the same bucket. If one key accounts for much of the work, a single long-running task can determine when the stage finishes.

## Benchmarks and license

The benchmark guide covers public input generation, independent answer checks, overhead and compression experiments, and the shared service API. The workload is derived from TPC-H. Its measurements are not official TPC-H results and cannot be compared with published TPC-H results. [Benchmark guide](docs/benchmarks.md) · [Run a two-worker query with S1](docs/benchmarks.md#run-q1-against-s1-on-one-machine) · [TPC-H](https://www.tpc.org/tpch/)

This project is available under the MIT License. [License](LICENSE) · [Third-party notices](THIRD_PARTY_NOTICES.md)
