"""Run one SF100 latency setting against the frozen snapshot and the shared service."""

import argparse
import gzip
import hashlib
import json
import random
import shutil
import time
import uuid
from pathlib import Path
from urllib.parse import unquote, urlencode
from urllib.request import urlopen

from check import compare
from codec import footer_summary
from paired import decode

from distduck.network import network_options, worker_factory
from distduck.objects import ObjectStore
from distduck.planner import Planner
from distduck.race import race
from distduck.runtime import engine, execute
from distduck.storage import bind_snapshot, files_sql, session_settings


def sha(blob):
    return hashlib.sha256(blob).hexdigest()


def counters(store, tables, source_prefix, run_prefix):
    def read(prefix):
        url = store.endpoint.rstrip("/") + "/__stats?" + urlencode({"prefix": prefix})
        with urlopen(url, timeout=30) as response:
            return json.load(response)

    source = source_prefix.strip("/")
    run = run_prefix.strip("/") + "/"
    if source and not run.startswith(source + "/"):
        return {"source": read(source + "/"), "run": read(run)}

    # A bucket-wide counter also includes the exchange. Restrict source reads to
    # prefixes drawn from the frozen input files and count each prefix only once.
    bucket_url = store.url()
    keys = sorted(
        {
            unquote(url.removeprefix(bucket_url))
            for table in tables.values()
            for url in table["files"]
        }
    )
    sources = {}
    for key in keys:
        if not any(key.startswith(prefix) for prefix in sources):
            sources[key] = read(key)
    return {"source_by_prefix": sources, "run": read(run)}


def remove_run(store, prefix):
    # Finish pagination before deleting keys that could affect continuation.
    objects = list(store.objects(prefix + "/"))
    for key, _ in objects:
        store.request("DELETE", key)
    return {"objects": len(objects), "bytes": sum(size for _, size in objects)}


def memory_observation(folder, cgroup):
    usage = shutil.disk_usage(folder)
    result = {
        "scratch_fs_used_bytes": usage.used,
        "scratch_fs_capacity_bytes": usage.total,
    }
    if cgroup is not None:
        for name in ("memory.current", "memory.max", "memory.swap.max"):
            result[name] = (cgroup / name).read_text().strip()
        try:
            result["memory.peak"] = (cgroup / "memory.peak").read_text().strip()
        except FileNotFoundError:
            result["memory.peak"] = None
        for name in ("memory.events", "memory.stat"):
            result[name] = {
                k: int(v)
                for k, v in (
                    line.split() for line in (cgroup / name).read_text().splitlines()
                )
            }
    return result


def run_case(a, store, tables, block, query, sql, workers, arm, delays):
    prefix = "runs/" + uuid.uuid4().hex
    root = a.out / f"{query}-w{workers}-b{block}-{arm}"
    root.mkdir()
    forced = arm in ("forced", "uncompressed", "profile", "profile-staged")
    coordinator_mb = (
        (getattr(a, "coordinator_mb", None) or a.memory_mb) if forced else a.memory_mb
    )
    cgroup = getattr(a, "cgroup_dir", None)

    def open_coordinator():
        db = engine(a.threads, coordinator_mb, root / "spill")
        try:
            bind_snapshot(db, tables)
            return db
        except BaseException:
            db.close()
            raise

    db = open_coordinator()
    pool = None
    pending_cleanup = set()
    try:
        expected = json.loads(
            gzip.decompress((a.kit / "oracle" / (query + ".json.gz")).read_bytes()),
            object_hook=decode,
        )
        schema = [r[:2] for r in db.execute("DESCRIBE " + sql).fetchall()]
        codec = "UNCOMPRESSED" if arm == "uncompressed" else "SNAPPY"
        factory = worker_factory(a)
        if forced:
            pool = factory(workers, a.threads, a.memory_mb, root)
            pool.start_all()
        phases = ("first", "warm") if forced or arm == "single" else ("first",)
        for phase in phases:
            dest = root / phase
            remote = dict(
                endpoint=store.endpoint,
                bucket=store.bucket,
                prefix=prefix + "/" + phase,
                tag_attempts=True,
            )
            if getattr(a, "listen", None):
                pending_cleanup.add(remote["prefix"])
            if phase == "warm":
                db = open_coordinator()
            phase_start = memory_observation(root, cgroup)
            before = counters(store, tables, a.input_prefix, remote["prefix"])
            started = time.monotonic()
            metrics = {}
            if forced:
                plan = Planner(db, tables, workers).compile(sql)
                result = execute(
                    plan,
                    pool,
                    dest,
                    remote=remote,
                    timeout=a.task_timeout,
                    exchange_codec=codec,
                    split_probe=arm.startswith("profile"),
                    stage_probe_reads=arm == "profile-staged",
                )
                trace = result
                publish_start = time.monotonic()
                result, _ = store.commit(
                    remote["prefix"] + "/result.json",
                    {k: result[k] for k in ("files", "schema")},
                )
                metrics["result_manifest_request_seconds"] = (
                    time.monotonic() - publish_start
                )
                rows = db.execute(
                    "FROM " + files_sql(result["files"], result["schema"])
                ).fetchall()
            elif arm == "single":
                rows = db.execute(sql).fetchall()
            else:
                # Pilot reserves the same half-budget for an unlaunched second leg.
                delay = (
                    a.timeout
                    if arm == "pilot"
                    else delays[query] * float(arm.removeprefix("race-"))
                )
                result, metrics = race(
                    sql,
                    tables,
                    dest,
                    workers,
                    a.threads,
                    a.memory_mb,
                    delay,
                    timeout=a.timeout,
                    task_timeout=a.task_timeout,
                    remote=remote,
                    pool_factory=factory,
                    settings=session_settings(db),
                )
                rows = db.execute(
                    "FROM " + files_sql(result["files"], result["schema"])
                ).fetchall()
            elapsed = time.monotonic() - started
            after = counters(store, tables, a.input_prefix, remote["prefix"])
            if [(d[0], str(d[1])) for d in db.description] != schema:
                raise ValueError(f"{query}: actual schema mismatch")
            worst = compare(expected, rows)
            if "winner" in metrics:
                loser = "local" if metrics["winner"] == "distributed" else "distributed"
                objects = list(store.objects(remote["prefix"] + "/" + loser + "/"))
                metrics["loser_remote_objects"] = len(objects)
                metrics["loser_remote_stored_bytes"] = sum(size for _, size in objects)
            if forced:
                metrics.update(
                    exchange_codec=codec,
                    row_group_target=122880,
                    run_id=trace["run_id"],
                )
                metrics["failed_attempts"] = sum(
                    e["status"] not in ("ok", "committed") for e in trace["trace"]
                )
                peaks = {}
                for t in trace["tasks"]:
                    if "peak_rss_bytes" not in t:
                        continue  # Older network daemons may return manifests without RSS.
                    label = f"{t['node']}/{t['pid']}" if "node" in t else str(t["pid"])
                    peaks[label] = max(peaks.get(label, 0), t["peak_rss_bytes"])
                metrics["worker_peak_rss_bytes"] = peaks
                if (
                    phase == "warm"
                    and block == 0
                    and arm in ("forced", "uncompressed")
                    and query in a.race_query
                ):
                    metrics["footer"] = footer_summary(
                        db, trace["tasks"], plan["stages"][-1]["id"], codec
                    )

            if arm == "pilot":
                if (
                    metrics["winner"] != "local"
                    or metrics["distributed_start"] is not None
                ):
                    raise RuntimeError(f"{query}: invalid standalone race calibration")
                delays[query] = metrics["commit"]
            cleanup = {"before": memory_observation(root, cgroup)}
            cleanup_error = None
            if metrics.get("retirement_confirmed", True) and not getattr(
                pool, "unconfirmed", None
            ):
                try:
                    cleanup["removed"] = remove_run(store, remote["prefix"])
                    cleanup["remaining_objects"] = sum(
                        1 for _ in store.objects(remote["prefix"] + "/")
                    )
                    if cleanup["remaining_objects"]:
                        raise RuntimeError(
                            "exchange prefix still contains objects after cleanup"
                        )
                    pending_cleanup.discard(remote["prefix"])
                    if forced:
                        for folder in dest.glob("s=*/t=*/a=*"):
                            shutil.rmtree(folder)
                        if not getattr(pool, "network", False):
                            try:
                                peers = pool.reset_engines()
                            except (
                                OSError,
                                EOFError,
                                RuntimeError,
                                TimeoutError,
                            ) as error:
                                cleanup["reset_error"] = (
                                    f"{type(error).__name__}: {error}"
                                )
                                raise
                            cleanup["reset_worker_pids"] = sorted(peers)
                            metrics["worker_peak_rss_bytes"].update(peers)
                except Exception as error:
                    cleanup_error = error
                    cleanup["error"] = f"{type(error).__name__}: {error}"
            db.close()
            cleanup["after"] = memory_observation(root, cgroup)
            record = dict(
                phase_start=phase_start,
                cleanup=cleanup,
                coordinator_mb=coordinator_mb,
                query=query,
                block=block,
                arm=arm,
                workers=workers,
                phase=phase,
                elapsed=elapsed,
                rows=len(rows),
                max_error=worst,
                source_prefix=a.input_prefix,
                run_prefix=remote["prefix"],
                delay_ms=a.latency_ms,
                read_cap_mib_s=a.read_cap_mib_s,
                write_cap_mib_s=a.write_cap_mib_s,
                bandwidth_scope=a.bandwidth_scope,
                verified=True,
                before=before,
                after=after,
                **metrics,
            )
            with (a.out / "trials.jsonl").open("a") as f:
                print(json.dumps(record), file=f)
            if cleanup_error is not None:
                raise cleanup_error
            print(query, workers, block, phase, arm, round(elapsed, 3), flush=True)
    finally:
        if pool:
            pool.close()
        db.close()
        if pending_cleanup:
            with (a.out / "deferred-cleanup.jsonl").open("a") as output:
                print(
                    json.dumps(
                        {
                            "run_prefix": prefix,
                            "retained_phases": sorted(pending_cleanup),
                        }
                    ),
                    file=output,
                )
        else:
            remove_run(store, prefix)


def main():
    p = argparse.ArgumentParser()
    for name in ("endpoint", "bucket", "input_prefix"):
        p.add_argument(name)
    for name in ("kit", "out"):
        p.add_argument(name, type=Path)
    p.add_argument(
        "--latency-ms",
        required=True,
        type=float,
        help="service startup setting, recorded as supplied",
    )
    p.add_argument(
        "--read-cap-mib-s",
        type=float,
        help="configured service read cap; omit for unlimited",
    )
    p.add_argument(
        "--write-cap-mib-s",
        type=float,
        help="configured service write cap; omit for unlimited",
    )
    p.add_argument(
        "--bandwidth-scope",
        help="where the service applies the cap, for example service-wide or per connection",
    )
    p.add_argument("--workers", nargs="+", type=int, default=[1, 2, 4])
    p.add_argument("--threads", type=int, default=8)
    p.add_argument("--memory-mb", type=int, default=4096)
    p.add_argument(
        "--coordinator-mb",
        type=int,
        help="coordinator engine budget in forced distributed arms",
    )
    p.add_argument(
        "--cgroup-dir",
        type=Path,
        help="current cgroup v2 directory, to record phase memory counters",
    )
    p.add_argument("--blocks", default=4, type=int)
    p.add_argument(
        "--task-timeout", type=float, default=300, help="seconds per worker attempt"
    )
    p.add_argument("--timeout", default=3600, type=float)
    p.add_argument("--query", nargs="+")
    p.add_argument("--race-workers", type=int, default=4)
    p.add_argument("--race-query", nargs="*", default=["Q01", "Q09", "Q18", "Q21"])
    network_options(p)
    a = p.parse_args()
    caps = [cap for cap in (a.read_cap_mib_s, a.write_cap_mib_s) if cap is not None]
    if caps and (min(caps) <= 0 or not a.bandwidth_scope):
        p.error(
            "record the positive configured caps and their scope for a bandwidth-limited run"
        )
    a.out.mkdir(parents=True, exist_ok=False)
    store = ObjectStore(a.endpoint, a.bucket)
    db = engine(1, 512, a.out / "setup")
    try:
        tables = store.snapshot(db, a.input_prefix)
    finally:
        db.close()
    manifest = json.loads((a.kit / "data-manifest.json").read_text())["tables"]
    if set(manifest) != set(tables):
        raise ValueError("service and frozen snapshot have different table names")
    for name, t in tables.items():
        ref = manifest[name]
        if (
            len(t["files"]) != 1
            or t["row_groups"] != ref["row_groups"]
            or sum(t["sizes"].values()) != ref["bytes"]
        ):
            raise ValueError(
                f"{name}: service input layout differs from the frozen manifest"
            )
    suite = json.loads((a.kit / "queries.json").read_text())
    hashes = json.loads((a.kit / "statements/sha256.json").read_text())
    requested = a.query or sorted(suite)
    receipts = json.loads((a.kit / "oracle/provenance.json").read_text())
    for q in requested:
        receipt = receipts[q]
        payload = gzip.decompress((a.kit / "oracle" / (q + ".json.gz")).read_bytes())
        if (
            sha(payload) != receipt["payload_sha256"]
            or receipt["sql_sha256"] != hashes[q]["sql_sha256"]
        ):
            raise ValueError(f"{q}: frozen answer fingerprint mismatch")
        frozen = (a.kit / "statements/parquet" / (q + ".sql")).read_bytes()
        if (
            sha(suite[q].encode()) != hashes[q]["base_sql_sha256"]
            or sha(frozen) != hashes[q]["sql_sha256"]
        ):
            raise ValueError(f"{q}: SQL fingerprint mismatch")
    (a.out / "environment.json").write_text(
        json.dumps(
            dict(snapshot=tables, arguments=vars(a), sql=hashes), default=str, indent=2
        )
    )
    delays = {}
    racing = [q for q in a.race_query if q in requested]
    for q in racing:
        run_case(a, store, tables, -1, q, suite[q], a.race_workers, "pilot", delays)
    for b in range(a.blocks):
        jobs = [(q, w) for q in requested for w in a.workers]
        random.Random(1717 + b).shuffle(jobs)
        for q, w in jobs:
            arms = ["single", "forced", "uncompressed"]
            if (int(q[1:]) + w + b) % 2:
                arms.reverse()
            offset = (int(q[1:]) + b // 2) % 3
            for arm in arms[offset:] + arms[:offset]:
                run_case(a, store, tables, b, q, suite[q], w, arm, delays)
        for q in racing:
            for arm in ("profile", "profile-staged"):
                run_case(a, store, tables, b, q, suite[q], a.race_workers, arm, delays)
        order = [(q, frac) for q in racing for frac in (0, 0.25, 0.5)]
        random.Random(2971 + b).shuffle(order)
        for q, frac in order:
            run_case(
                a, store, tables, b, q, suite[q], a.race_workers, f"race-{frac}", delays
            )
    records = [
        json.loads(line) for line in (a.out / "trials.jsonl").read_text().splitlines()
    ]
    missing = [
        q
        for q in racing
        if not any(
            r["query"] == q and (r.get("work_overlap_seconds") or 0) > 0
            for r in records
        )
    ]
    if missing:
        raise RuntimeError(
            f"No overlap was confirmed for these queries: {missing}; inspect overlap_observation in trials.jsonl"
        )


if __name__ == "__main__":
    main()
