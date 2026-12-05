# Running the benchmarks

Run the commands from the repository root. The scripts use DuckDB 2.0.1 and Python's standard library. Local trials run on one host. Worker count changes how a fixed thread and memory budget is divided. Such trials measure query and exchange overhead; multi-host scalability needs measurements on separate machines.

## Generate a workload

```sh
uv sync --locked
uv run python bench/make_inputs.py runs/sf10 --sf 10
```

Start at `--sf 0.1` for a smoke test. Higher scale factors need space for generation, both Parquet layouts, exact multiset checks, and temporary exchange data. The generator runs DuckDB's `dbgen`, obtains the 22 SQL statements from `tpch_queries()`, and runs them in a single DuckDB connection over the original Parquet files to create reference answers. Q11 uses the fraction `0.0001 / scale_factor`, which gives `0.00001` at SF10. It adds the part key to the final sort to make equal-value ties deterministic. These are result comparisons against standalone DuckDB on the generated data. [DuckDB TPC-H extension](https://duckdb.org/docs/current/core_extensions/tpch)

| Generated path under the kit | Purpose |
| --- | --- |
| `original/<table>.parquet` | One Zstandard Parquet file per table, with a 122,880-row target. Shared-object experiments use this layout. |
| `snapshot/<table>/*.parquet` | Multi-file input for local workers. `snapshot/manifest.json` records file hashes. Preparation checks names, types and both directions of `EXCEPT ALL`. |
| `queries.json`, `statements/parquet/Q01.sql` … `Q22.sql` | A query-name-to-SQL mapping for the harness and individual SQL files for the CLI. |
| `oracle/Q01.json.gz` … `Q22.json.gz` | Ordered JSON arrays of rows. Decimal and temporal values have explicit type tags. The provenance file records each query and answer hash. |
| `data-manifest.json`, `statements/sha256.json` | Table sizes and row-group counts, scale factor, query parameters and SQL fingerprints. |

Keep one generated kit for all arms of an experiment. Regenerating at the same scale can produce a different physical layout. For comparisons with another engine, use the same files, SQL, resource budget and answer hashes.

## Local correctness and timing

```sh
kit=runs/sf10
uv run python bench/rebind.py "$kit/snapshot" "$kit/queries.json" runs/rebind
uv run python bench/check.py "$kit/snapshot" "$kit/queries.json" runs/check --workers 1 2 4
uv run python bench/paired.py "$kit/snapshot" "$kit/queries.json" "$kit/oracle" runs/paired
uv run python bench/evidence.py runs/paired runs/evidence --paired
uv run python bench/sensitivity.py "$kit/original" "$kit/snapshot" "$kit/queries.json" "$kit/oracle" runs/sensitivity
uv run python bench/report.py runs/paired runs/sensitivity runs/report
```

The default timing suite uses 22 queries, 1/2/4 workers and four counterbalanced blocks. Within each arm a fresh session runs the same SQL twice. The first and warm measurements include complete result fetching. Worker startup is recorded separately and the OS file cache stays enabled. The harness checks row order, multiplicity, NULLs and physical return types. Integers and decimals compare exactly; floating-point values allow `1e-10` relative or `1e-9` absolute error. The empty-input graph provides a separate estimate of fixed stage overhead.

For a shorter check, pass `--workers 2 --blocks 1` to `bench/paired.py`. The full report expects the default matrix. Use `uv run python bench/retry.py --help` for a four-block comparison of a healthy query, a worker lost before commit and a worker lost after commit but before acknowledgement.

## Time and bytes attributable to exchange

```sh
uv run python bench/codec.py "$kit/snapshot" "$kit" runs/codec
uv run python bench/attribution.py "$kit/snapshot" "$kit/queries.json" "$kit/oracle" runs/barriers
uv run python bench/resident.py "$kit/snapshot" "$kit" runs/paired runs/resident
uv run python bench/attribution_report.py runs/barriers runs/resident runs/paired runs/evidence
```

The codec experiment changes only intermediate Parquet compression. It records actual file bytes and, outside the timed interval, footer encodings and row-group sizes. The one-worker probe creates temporary tables between decoding, computation and encoding. This changes opportunities for pipelining and projection pushdown, so its timings appear separately from ordinary execution. A second control replays the same stages in the same order using temporary tables for intermediate results. Those tables can spill. CPU time summed across threads and service request durations can overlap in wall time.

## Shared object storage

The benchmark client expects an **anonymous path-style HTTP(S) test service**. It needs HEAD and ranged GET, single PUT of immutable files, `If-None-Match: *` with HTTP 412 for a losing commit, ListObjectsV2 with prefix and continuation-token support, and DELETE for cleanup. The suite also reads `GET /__stats?prefix=…` counters. S1 supplies this endpoint. With a key prefix such as `inputs/`, its JSON response includes `by_prefix.requests` and `by_prefix.body_bytes`, plus the same counters by operation in `by_request_type`. The suite keeps a snapshot before and after each execution so the source reads and exchange traffic can be measured independently. The client supports DuckDB HTTP reads and single uploads of at most 5 GiB.

### Run Q1 against S1 on one machine

From the root of this repository, use Cargo to install S1 v0.1.0. Put Cargo’s binary directory on your PATH, then start the service in one terminal. [S1 service reference](https://github.com/leiysky/s1/tree/v0.1.0)

```sh
cargo install --locked --git https://github.com/leiysky/s1 --tag v0.1.0 s1
mkdir -p runs/s1-store
s1 --root runs/s1-store --bucket bench --address 127.0.0.1:19000
```

In a second terminal at the same repository root, generate the small workload, upload the eight source files, and run one benchmark block. The two distributed variants start two local worker processes and share the same HTTP service:

```sh
endpoint=http://127.0.0.1:19000
(
  set -e
  uv sync --locked
  uv run python bench/make_inputs.py runs/s1-kit --sf 0.1
  for file in runs/s1-kit/original/*.parquet; do
    curl --fail --silent --show-error --upload-file "$file" "$endpoint/bench/inputs/$(basename "$file")"
  done
  uv run python bench/remote_suite.py "$endpoint" bench inputs runs/s1-kit runs/s1-q1 \
    --latency-ms 0 --workers 2 --threads 4 --memory-mb 1024 --blocks 1 --query Q01 --race-query
)
```

Passing `--race-query` with no query names skips the race runs. This leaves six verified four-row results in `runs/s1-q1/trials.jsonl`, one first and one warm execution each for the single-process reference, distributed Snappy exchange, and distributed uncompressed exchange. In the distributed records, `cleanup.remaining_objects` should be zero. Each distributed `trace.json` identifies the processes that performed the tasks. Inspect live source counters with `curl "$endpoint/__stats?prefix=inputs/"`. Stop S1 with Ctrl-C when finished. To repeat the benchmark on the same inputs, reuse the kit and choose a new output directory.

### Run a larger workload

Generate a kit as above and make its eight `original/*.parquet` files available under one input prefix. For example, if the bucket is `bench` and the input prefix is `frozen/sf100`, a table is reachable as `$ENDPOINT/bench/frozen/sf100/lineitem.parquet`. Oversized source files can be provisioned in the service's backing directory. A separate writable `runs/` prefix holds query output. The generator's SQL uses the table names bound to the snapshot by the client.

```sh
uv run python bench/make_inputs.py runs/sf100 --sf 100
uv run python bench/remote_suite.py "$ENDPOINT" bench frozen/sf100 runs/sf100 runs/remote-5ms \
  --latency-ms 5 --workers 1 2 4 --threads 8 --memory-mb 4096 --task-timeout 900
```

Configure network latency and bandwidth **on the service**. The command-line values record the settings used for that trial. Keep other readers off the input prefix during measurement. The suite saves before/after service counters for source and run prefixes, then reclaims that run's objects. For inputs at the bucket root, pass `''` as the input prefix. The `source_by_prefix` field then holds separate counters for the input file prefixes, and `run` covers only the current exchange and result files. For the cross-host control path, add the same `--listen`, TLS and token-file options as the network CLI and start the daemons before running the suite. [Network workers](network-workers.md)

For memory-constrained comparisons, use identical cgroup hard limits, swap settings, CPU affinity, engine budgets and scratch limits on both engines. In the 4 GiB two-worker Q1 calibration, each worker gets 1,280 MiB, the coordinator gets 128 MiB and the tmpfs limit is 256 MiB. Together these ceilings use 71.875% of the container. Pass `--memory-mb 2560 --coordinator-mb 128 --cgroup-dir /sys/fs/cgroup` inside that container. Record the actual scratch usage at phase boundaries. The cgroup peak includes charged file pages, tmpfs and the other processes in the container. Kernels without `memory.peak` report a null peak. The 128 MiB coordinator budget covers Q1’s four result rows. Before running all 22 queries, check the largest result set and peak coordinator memory within the same total budget.

Between first and warm execution the suite deletes the completed exchange, verifies an empty run prefix and opens a fresh coordinator connection. In forced local-worker runs it also opens fresh DuckDB databases in the same worker processes. The warm run retains OS file pages. This also applies to the `single` arm. Earlier versions kept the DuckDB connection and its caches for this arm, so keep those measurements in a separate series. Network workers already create a fresh task process per attempt. Each trial records per-process RSS high-water marks in bytes, keyed by PID or node/PID. These marks cover the lifetime through the observation, including earlier phases for reused PIDs. A worker killed before it reports may have no recorded peak. Use the cgroup peak for the combined footprint. List retried queries and changes in the cgroup OOM counters separately from ordinary timings.

Distributed benchmark workers attach `x-goose-attempt` to bucket reads, uploads and manifest requests. Its value is the run ID, stage, task and one-based attempt number, separated by slashes. Match it to `attempt_tag` in the trace to attribute actual transferred bytes when the service groups counters by this header. Coordinator, standalone and cleanup requests have no worker tag.

One-file tables are partitioned by contiguous row-group ranges. Each exchange uses a soft 1 GiB file-size target with a 5 GiB hard upload limit.

The main distributed arm uses Snappy with a 122,880-row target. A paired arm uses uncompressed Parquet and the same target. Both settings are project choices. DuckDB chooses per-column encodings. Repeat at 0, 5 and 20 ms latency, then at matching latency with and without the configured bandwidth cap. Use `--read-cap-mib-s`, `--write-cap-mib-s` and `--bandwidth-scope` to record that cap. Compare paired query time with actual bytes and requests. A reversal in query ordering brackets a crossover between the measured conditions.

For Q1, Q9, Q18 and Q21, a same-budget local pilot calibrates distributed launch delays of 0%, 25% and 50% of the observed local time. The suite records whether local and distributed work actually overlap. Additional diagnostic arms time range reads, CPU, encoding, uploads, manifest requests and local persistence. One arm downloads entire objects before timing local decoding; its transfer volume can differ from a normal range read. Report data objects, metadata, result publication, service processing and injected delays separately.

## Scope of the results

The workload is derived from TPC-H. Its results are not official TPC-H benchmark results and cannot be compared with published TPC-H results. Comparisons to DuckDB Scales itself require running that product under matched conditions. [TPC-H](https://www.tpc.org/tpch/) · [DuckLabs description of its system and measurements](https://ducklabs.com/news/2026/12/01/duckdb-scales)
