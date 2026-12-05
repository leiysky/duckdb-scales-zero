# Distributed DuckDB reference

This project reconstructs a distributed DuckDB architecture from public descriptions. It contains independent implementation choices, and measurements apply only to this implementation.

A coordinator takes one read-only SQL statement, obtains its optimized logical plan through DuckDB 2.0.1's C++ SQL exporter, and compiles the exported syntax tree into self-contained worker SQL. Workers are independent DuckDB processes. A worker sees only the frozen input files and the committed outputs it needs. The first milestone uses shared local files with object-store commit semantics.

## Run a query

Use Python 3.11 or newer and install this directory with `python -m pip install -e .`. Create a snapshot from a directory containing one Parquet file per table. Preparation checks both directions with `EXCEPT ALL` and writes the original and generated file hashes. Keep the resulting files immutable for the duration of all queries.

```sh
python bench/prepare.py /data/original /data/sf10
distduck /data/sf10 q1.sql runs/q1 --workers 4 --threads 8 --memory-mb 4096 --print-rows
distduck /data/sf10 q1.sql runs/q1-race --mode race --delay 3
```

A query refers to snapshot tables by directory name. Each command creates a new run directory. The coordinator publishes a complete result through `result.json`. Each manifest identifies the files and their logical schema. Use `--print-rows` for interactive inspection. The result reader restores 128-bit integers from exact text because DuckDB's built-in Parquet writer otherwise converts them to doubles. A distributed run also writes its stage plan, per-task input list, worker PID, attempts, committed output objects, counts and timing to the run directory. Keep standalone runs when investigating them; the benchmark harness reclaims data after validation.

## Public design and reconstruction choices

|Origin|Behavior|
|---|---|
|原文写明 · Public design|A coordinator cuts an optimized logical plan into stages. Workers plan and execute a self-contained SQL task over input files. Shared object storage carries stage outputs.|
|原文写明 · Public design|Grouped aggregation computes local partials, partitions by group key, and combines each bucket. At-least-once tasks retry independently and the first successful commit wins. A local copy of the query starts first and races a delayed distributed copy.|
|我们推测 · Reference implementation|The coordinator calls `EXPLAIN (SQL)`, which uses DuckDB's native logical-plan SQL exporter. DuckDB's own parser and printer handle binding-preserving expressions. Operators are classified by their SQL semantics. Source names, query IDs and reference results do not select implementations. Unsupported plan shapes raise errors.|
|我们推测 · Reference implementation|A stage starts when its producers have committed every logical task. Independent branches may overlap. Scan work is split over a fixed file list. Workers process the largest ready tasks first; same-key skew can still leave a single long task. Bucket count defaults to worker count. `--buckets` permits a separate skew experiment.|
|我们推测 · Reference implementation|Compatible equijoin inputs share the same typed hash partitioning. A nullable MARK join can require knowledge of NULLs outside a bucket, so its build side is replicated. A null-safe equality key permits partitioning. Non-equality scalar comparisons broadcast the single row. A full outer join without suitable keys gathers both sides. Global order and LIMIT gather the projected result.|
|我们推测 · Reference implementation|Each attempt writes immutable Parquet objects in its own directory. A completely written manifest is fsynced and hard-linked into the common task key with create-if-absent semantics. Competing attempts have independent output paths. Only a winning manifest is consumed. A worker lost after commit can be acknowledged from the stored manifest. A failed task has three attempts; SQL errors surface immediately.|
|我们推测 · Reference implementation|Race delay defaults to three seconds. Both paths share one aggregate thread and memory budget. The coordinator commits the first complete result, interrupts the losing work and retires its processes. The run records result-commit and process-retirement times separately. The local-only and force-distributed benchmarks use the full budget in separate trials.|

The DuckLabs article describes aggregation, inter-stage communication, speculation and retry. Its published results concern its own system, hardware and data. [Architecture and query lifecycle](https://ducklabs.com/news/2026/12/01/duckdb-scales) · [DuckDB announcement](https://duckdb.org/2026/12/01/duckdb-scales)

## Reproduce M1

The `queries.json` input is a mapping from query names to SQL. Use the SF10 suite and typed oracles from benchmark #39 (Q11 threshold 0.00001 with deterministic ties). The eight original Parquet files, multi-file snapshot and SQL stay frozen across topologies. CPU and memory limits apply uniformly across queries. DuckDB optimizer settings use the defaults.

```sh
python bench/rebind.py /data/sf10 queries.json runs/rebind
python bench/check.py /data/sf10 queries.json runs/check --workers 1 2 4
python bench/paired.py /data/sf10 queries.json /data/oracle runs/paired
python bench/evidence.py runs/paired runs/evidence --paired
python bench/sensitivity.py /data/original /data/sf10 queries.json /data/oracle runs/sensitivity
python -m unittest discover -s tests -v
```

The timing harness runs four fixed-seed counterbalanced blocks, consuming every result and checking each against the independent oracle. First and second executions share a session within one arm. OS file cache eviction is not attempted. Process setup is recorded separately. A second pass with the same distributed stage graph and zero input rows measures scheduling and exchange overhead. This sample includes SQL compilation inside workers and empty object commits. Data-dependent overhead can be larger.

M2 adds a shared S3-compatible service and latency injection. M3 measures multi-node scalability and worker loss once resources are available.

## One-worker attribution

Run the ordinary and instrumented arms on the frozen SF10 multi-file snapshot. The split probe materializes exchange readers and stage output in temporary tables to time the read, operator and Parquet COPY separately. DuckDB reports I/O time and the worker reports CPU separately from elapsed time. The resident control replays the measured one-worker task order with DuckDB temporary tables carrying intermediate results and the same on-disk final result. Temporary tables can spill under the 4 GiB worker budget.

```sh
PYTHONPATH=. python bench/attribution.py /data/sf10 /fixture/queries.json /fixture/oracle runs/barriers
PYTHONPATH=. python bench/resident.py /data/sf10 /fixture runs/paired runs/resident
PYTHONPATH=. python bench/attribution_report.py runs/barriers runs/resident runs/paired runs/evidence
```

## SF100 shared-object experiment

Use the frozen eight original Parquet files from the #39 SF100 kit under a read-only input prefix. The service can expose these files from its backing directory. Stages split a single large table into contiguous Parquet row-group ranges according to its footer. Each worker uploads immutable exchange objects with a single PUT and publishes its task manifest with conditional PUT. Both forced execution and speculation publish the result manifest in the same service.

Run the following once per independent 0, 5 and 20 ms service setting, using a new output directory. The latency argument records the configured value. The driver verifies SQL and answer hashes, table names, file sizes, row-group counts, output names, types and ordered row values. It records separate service counter snapshots for the input and query prefixes around each execution, before run-prefix cleanup. The source prefix must have no competing readers while measuring.

```sh
PYTHONPATH=. python bench/remote_suite.py "$ENDPOINT" bench frozen/sf100 /path/to/SF100-kit runs/sf100-5ms --latency-ms 5
```

Standalone and forced trials alternate within four blocks. Speculation on Q1, Q9, Q18 and Q21 uses a same-budget local pilot to set launch delays at 0%, 25% and 50% of its completion time. The driver records worker task start, local start and winner publication on the common monotonic clock for this single-host experiment. It requires positive observed overlap for each selected query. Service counters capture partial loser uploads and shared source reads. The local loser byte count covers local temporary files. Cross-host timing needs coordinator-side observations.

The main distributed arm writes Parquet with Snappy and a 122,880-row target. The paired sensitivity changes only the intermediate compression to UNCOMPRESSED. DuckDB selects physical per-column encodings. Both use a soft 1 GiB target per remote exchange object; the uploader enforces the service's 5 GiB limit on the finished object. The original SF100 inputs and final result encoding are identical in both arms. The article specifies file-based exchange through shared storage. The choice of Parquet, codec, row-group size and target file size is ours. [DuckLabs architecture](https://ducklabs.com/news/2026/12/01/duckdb-scales)

The first block captures actual footer encodings, column-chunk compression and row-group sizes for the focus queries after the warm timing and counter snapshot. The local sensitivity can be reproduced with the following command.

```sh
PYTHONPATH=. python bench/codec.py /data/sf10 /fixture runs/codec
```

The separate diagnostic arms retain normal stage dependencies and use Snappy. One reads the usual HTTP ranges into temporary tables and reports the DuckDB reader's combined elapsed time, process CPU and I/O metrics. The other downloads complete exchange data objects into scratch files, then times local Parquet decoding and table construction. Its byte and request counts can differ from the normal range reader. Both report encoder/COPY time, client PUT time, per-task manifest-request time and the local manifest mirror separately. The service counter snapshots exclude footer inspection, object enumeration and cleanup. Separate intermediate data objects, stage metadata, final data and result manifests when aggregating calls. Combine service duration histograms only from raw bucket counts, keeping injected delay and real service processing separate.


Repeat the codec arms with a bandwidth cap at the same fixed RTT as the unlimited run. Pass the service's actual limits using `--read-cap-mib-s`, `--write-cap-mib-s` and `--bandwidth-scope`; these arguments record the service configuration. Keep the input, workers, thread and memory budgets and four paired blocks fixed. Use the request counters for achieved throughput and wire bytes, reporting reads, writes, metadata and injected service delay separately. An observed reversal brackets the crossover between tested conditions. Otherwise report the measured range.
