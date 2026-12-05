# Run network workers

A coordinator accepts one query at a time. Each worker daemon connects to it, takes one task at a time and starts a DuckDB child process for that task. Run multiple daemons with different names on a large machine for additional concurrent tasks. Each daemon needs a writable local scratch directory for spill and temporary files awaiting upload.

All machines need the same project revision, DuckDB version, network access to the shared object service and its read/write permissions. Input tables, exchange files and the final result are objects in one bucket. The coordinator distributes SQL and object references over the control connection. A worker never needs access to a coordinator or peer filesystem. The coordinator records a local copy of the result manifest in its run directory.

Each task inherits the coordinator’s DuckDB SQL settings for timezone, calendar, ordering, collation, division, floating-point operations, casts, binding and identifier handling. It also inherits Parquet source decoding options, including binary strings, NaN statistics and GeoParquet conversion. The task manifest records the exact settings, and local workers use the same path. Parquet exchanges carry typed SQL values, so binary results stay binary even when source bytes are read as strings. The allowlist in [storage.py](../distduck/storage.py) was checked against DuckDB 2.0.1 with ICU, JSON, Parquet and HTTPFS loaded. The supported query language is the built-in DuckDB SQL grammar over the frozen snapshot. Worker resource budgets, credentials, installed extensions and paths belong to each host. A task whose control message exceeds 32 MiB fails at dispatch.

## Start the daemons

Run `uv sync --locked` in each checkout. Provision a TLS certificate for the coordinator hostname and distribute its CA certificate to the workers. Generate a random shared secret once with `(umask 077; openssl rand -hex 32 > "$TOKEN_FILE")` using a new file path. Install the same secret file on the coordinator and workers using your deployment's secret manager. Supply paths to those files in the commands below.

Run this on each worker host. Set a unique `NODE` name per daemon. The daemon reconnects between coordinator runs.

```sh
uv run distduck-worker "https://$COORDINATOR_HOST:9443" \
  --name "$NODE" --threads 4 --memory-mb 2048 --scratch "$SCRATCH" \
  --token-file "$TOKEN_FILE" --ca "$CA_CERT"
```

The control listener accepts an explicit private IPv4 address. Connections across hosts require TLS and workers verify the coordinator certificate. Both sides require the shared secret. For a local test, bind the coordinator to `127.0.0.1`, use an HTTP worker URL and omit the TLS files. All authenticated daemons and query authors are trusted. The object service has a separate access policy.

## Run a query

Make the eight original Parquet files from the benchmark kit available in a shared bucket under `frozen/sf1/`. Use an object endpoint reachable at the same URL from every machine. It must support conditional creation with `If-None-Match: *` and return HTTP 412 for an existing object. [Object service requirements](benchmarks.md#shared-object-storage)

```sh
uv run distduck frozen/sf1 runs/sf1/statements/parquet/Q01.sql runs/network-q01 \
  --listen "$COORDINATOR_IP:9443" --tls-cert "$SERVER_CERT" --tls-key "$SERVER_KEY" \
  --token-file "$TOKEN_FILE" --object-endpoint "$ENDPOINT" --bucket "$BUCKET" \
  --workers 2 --threads 8 --memory-mb 4096 --print-rows
```

The first argument is the input key prefix. Use `''` for tables at the bucket root. Two registered daemons in this example each reserve four threads and 2048 MiB. The coordinator waits up to `--connect-timeout` seconds (default 30) for the requested number of eligible nodes at startup. After a loss, surviving nodes can finish the remaining tasks. Use a fresh local run directory for each invocation. The CLI leaves the shared run prefix available for inspecting the outputs. Its URL is recorded in `result.json`.

Add `--mode race --delay 0.1` to the same command with a fresh run directory. The local leg runs on the coordinator. Only the distributed leg uses the remote daemons, and both legs share the declared thread and memory budgets. Each node must have capacity for the per-daemon share selected by the coordinator.

## Recovery, cancellation and timing

The daemon reuses one HTTP/1.1 control connection across heartbeats and leases, reconnecting after connection loss. The worker sends heartbeats independently of its DuckDB child. After `--heartbeat-timeout` seconds of silence (default 10), the coordinator revokes the lease. The per-attempt deadline is controlled separately by `--task-timeout`. A disconnected daemon stops its child after losing contact. When a daemon exits abruptly, the child also watches for the death of its parent.

Each task writes files under a fresh attempt prefix. The first conditional creation of the task manifest selects the output, including when an earlier attempt wins after losing its lease. On loss, the coordinator reads that manifest before retrying. Coordinator expiry and worker-side cancellation are observed independently. During a partition an old and a reassigned attempt can both run. The trace counts a late winner in `late_commits_after_loss` when the first check after loss found no manifest and a later read identified that revoked lease as the winner. A manifest already visible at the first check has no known commit order relative to expiry. Downstream tasks read files named by the winning manifests. An abrupt process loss can leave temporary scratch files and unreferenced attempt objects. The benchmark suite removes a measured run prefix after its workers retire. If retirement is uncertain or a network phase fails, the suite records the retained prefix in `deferred-cleanup.jsonl` for removal once every writer has stopped.

A winning query publishes one result manifest. The coordinator requests cancellation and each daemon terminates and joins its outstanding child before acknowledging retirement. If a disconnected daemon cannot acknowledge, the race report records its instance under `unconfirmed_nodes`. Coordinator dispatch, result publication and retirement use the coordinator's monotonic clock. Worker-local elapsed durations can be compared as durations. The race report's `remote_retired_seconds` records confirmed remote retirement relative to query start, and `loser_stored_bytes_at_retirement` counts loser object bytes present at the end. That byte count includes uploads before winner publication. A transfer interrupted before object creation is visible only in service-side request counters. Network overlap is a lower bound computed from observed worker activity. A launched leg with no confirmed overlap reports `work_overlap_seconds: null` and `overlap_observation: "unobserved"`. A recovered manifest can establish who won even when the duration of the winning conditional write is unavailable.

For each cloud scaling run, record the heartbeat timeout, daemon counts and budgets per physical host, and round-trip latency from each worker host to the coordinator. Measure control-network RTT separately from task acknowledgements, which include work and polling. Report throughput alongside these settings.
