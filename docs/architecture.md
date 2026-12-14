# Architecture

`duckdb-scales-zero` is a compact, readable reference implementation of the distributed DuckDB execution model described by DuckLabs: a Python coordinator compiles a DuckDB optimized logical plan into a DAG of self-contained SQL stages, dispatches tasks to independent DuckDB worker processes over leases, and exchanges intermediate Parquet data exclusively through shared storage (local filesystem or S3-compatible object store).

## System overview

```mermaid
flowchart LR
    SQL["Read-only SQL"] --> Coord["Coordinator (distduck/planner.py)"]
    Coord -->|"EXPLAIN (SQL) + json_serialize_sql"| DuckOpt["DuckDB 2.0.1 Optimizer"]
    DuckOpt --> DAG["Stage DAG (plan.json)"]
    DAG --> Sched["Lease Scheduler (runtime.py / network.py)"]
    Sched -->|"HTTP(S) / Pipe: self-contained SQL"| W1["DuckDB Worker 1"]
    Sched -->|"HTTP(S) / Pipe: self-contained SQL"| W2["DuckDB Worker 2"]
    Sched -->|"HTTP(S) / Pipe: self-contained SQL"| Wn["DuckDB Worker N"]
    W1 <-->|"Parquet exchange + conditional PUT commit.json"| Store[("Frozen Snapshot & Object Store (FS / S1 / S3)")]
    W2 <-->|"Parquet exchange + conditional PUT commit.json"| Store
    Wn <-->|"Parquet exchange + conditional PUT commit.json"| Store
```

Workers never communicate directly with each other. Every stage boundary writes immutable Parquet files under a fresh attempt prefix (`s=<stage>/t=<task>/a=<attempt>/`) and publishes a single task manifest (`s=<stage>/t=<task>/commit.json`) using atomic create-if-absent semantics.

## Stage compilation (`distduck/planner.py`)

Rather than re-implementing a SQL optimizer in Python, the coordinator delegates binding, projection pushdown, predicate pushdown, subquery decorrelation, and join ordering to DuckDB 2.0.1 via `EXPLAIN (SQL)`, then parses the exported optimized SQL with `json_serialize_sql` and lowers it into stages:

| SQL construct | Distributed strategy |
| --- | --- |
| Table scans (`read_parquet`) | Multi-file tables are striped across workers; single-file tables split into disjoint contiguous `file_row_group_number` ranges. |
| Decomposable aggregates (`sum`, `count`, `avg`, `min`, `max`, `bool_*`, `bit_*`, `any_value`, with `FILTER`) | Two-stage partial aggregation per worker followed by hash exchange on group keys and final combination. |
| Non-decomposable / `DISTINCT` / ordered aggregates | Hash exchange on group keys (`raw grouped exchange`), then per-bucket evaluation. |
| Equijoins (`INNER`, `LEFT`, `RIGHT`, `SEMI`, `ANTI`, `MARK`, `FULL`) | Small tables (`<= --broadcast-mb` and `> 4×` smaller than probe) broadcast without shuffling the probe side; larger joins hash-exchange both sides (reusing already co-partitioned keys). |
| Non-equijoins & `CROSS JOIN` | Broadcast one input so every probe lane sees the complete build side (or gather both sides for `FULL`). |
| `WINDOW` functions | Common non-empty `PARTITION BY` keys hash-exchange (`window partition exchange`) so windows run in parallel across workers; unpartitioned or disjoint-partition windows gather to one lane. |
| `SELECT DISTINCT` & `DISTINCT ON` | `SELECT DISTINCT` pre-deduplicates per lane, hash-exchanges, and deduplicates per bucket; `DISTINCT ON (k...)` hash-exchanges on `k...` and evaluates per bucket. |
| Set operations (`UNION [ALL]`, `INTERSECT [ALL]`, `EXCEPT [ALL]`) | Equal-lane `UNION ALL` preserves parallel lanes; `UNION`, `INTERSECT`, `EXCEPT`, and mixed-lane `UNION ALL` hash-exchange all branches on full output columns. |
| `ORDER BY ... LIMIT [OFFSET]` | Pushes local `ORDER BY ... LIMIT (limit + offset)` onto every parallel lane before the single-lane gather stage. |
| CTEs | Materialized once (`mode="keep"`) and reused by downstream references. |

Use `distduck <snapshot> -c "<sql>" --explain` (or `--explain-mermaid`) to inspect the exact compiled stage DAG for any query.

## Fault tolerance and conditional commits

```mermaid
sequenceDiagram
    participant C as Coordinator
    participant W1 as Worker A (attempt 1)
    participant W2 as Worker B (attempt 2)
    participant S as Object Store

    C->>W1: Dispatch (stage s, task t, lease L1)
    W1->>S: PUT .../a=<a1>/e=0/...parquet
    W1->>S: PUT .../commit.json (If-None-Match: *)
    S-->>W1: 200 OK (attempt a1 wins)
    Note over W1,C: Network partition / lost acknowledgement
    C->>S: GET .../commit.json (recovery check)
    alt Manifest already committed
        S-->>C: 200 OK (winner = a1)
        Note over C: Task (s, t) marked complete without rerun
    else Not yet committed
        S-->>C: 404 Not Found
        C->>W2: Retry (stage s, task t, lease L2)
        W2->>S: PUT .../a=<a2>/e=0/...parquet
        W2->>S: PUT .../commit.json (If-None-Match: *)
        Note over S: First conditional PUT wins (200); loser receives 412
    end
```

- **Local filesystem**: atomic `os.link()` from a `fsync`-ed temporary file to `commit.json`.
- **Object storage (S1 / S3 / S3 Express / R2 / MinIO)**: conditional `PUT` with `If-None-Match: *`. The first writer succeeds (`200`); any racing attempt receives `412 Precondition Failed` and reads the winning manifest.
- **Orphan reclamation**: after a stage commits, unreferenced attempt directories are cleaned up and counted in `trace.json`.

## Speculative race mode (`distduck/race.py`)

In `--mode race`, the coordinator starts a local DuckDB process immediately while holding back the distributed engine for `--delay` seconds:

- Fast queries finish locally before the delay expires — zero worker startup or shuffle overhead.
- Heavy queries trigger the distributed stage plan once the delay passes; both legs run within the combined thread and memory budget.
- The first leg to publish `result.json` via atomic create-if-absent wins; the coordinator immediately cancels and reaps the losing leg and records overlap and retirement metrics in `race.json`.
