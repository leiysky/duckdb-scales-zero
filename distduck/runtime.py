"""Execute dependent stages with leases on independent DuckDB worker processes."""

import hashlib
import json
import math
import multiprocessing as mp
import os
import resource
import shutil
import sys
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from multiprocessing.connection import wait
from pathlib import Path

import duckdb

from .diagnostic import split_copy
from .objects import ObjectStore
from .planner import INPUT
from .runtime_filter import (
    RF_MODES,
    build_worker_bloom,
    choose_bloom_words,
    compact_semi_keys,
    extract_task_key_stats,
    merge_bloom_files,
    merge_key_stats,
    unquote_ident,
    wrap_probe_sql,
)
from .storage import (
    apply_settings,
    commit,
    files_sql,
    integer_wire_projection,
    session_settings,
)


def engine(threads, memory_mb, scratch):
    return duckdb.connect(
        config={
            "threads": threads,
            "memory_limit": f"{memory_mb}MiB",
            "temp_directory": str(scratch),
        }
    )


def mark_work(path, stamp):
    try:
        with Path(path).open("x") as f:
            f.write(str(stamp))
    except FileExistsError:
        pass


def peak_rss_bytes():
    rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return rss if sys.platform == "darwin" else rss * 1024


def run_attempt(db, job):
    remote = job.get("remote")
    if not remote:
        return execute_attempt(db, job, None)
    tag = job.get("attempt_tag")
    store = ObjectStore.from_remote(remote, attempt_tag=tag)
    secrets = store.configure_duckdb(db)
    try:
        return execute_attempt(db, job, store)
    finally:
        store.clear_duckdb(db, secrets)


def execute_attempt(db, job, store):
    stage, task = job["stage"], job["task"]
    base = Path(job["root"]) / f"s={stage['id']}" / f"t={task}"
    attempt = uuid.uuid4().hex
    out = base / f"a={attempt}"
    out.mkdir(parents=True)
    sql = job["sql"]
    keys = stage["keys"]
    if keys:
        sql = f"SELECT *, hash({', '.join(keys)}) % {stage['buckets']} AS __dd_bucket FROM ({sql}) output"
        dest, flags = out / "e=0", ", PARTITION_BY (__dd_bucket)"
    else:
        dest, flags = out / "b.parquet", ""
    if job.get("roll_exchange"):
        # Leave ample space below the 5 GiB ceiling for the final row group.
        flags += ", FILE_SIZE_BYTES '1GiB', PER_THREAD_OUTPUT FALSE"
    if job.get("exchange_codec"):
        flags += f", COMPRESSION {job['exchange_codec']}, ROW_GROUP_SIZE 122880"
    start = time.monotonic()
    if job.get("race_clock"):
        mark_work(job["race_clock"], start)
    usage = resource.getrusage(resource.RUSAGE_SELF)
    if job.get("fault") == "before_data":
        os._exit(73)
    if job.get("rf_empty_short_circuit"):
        rows = []
    elif "probe_inputs" in job:
        rows, samples = split_copy(db, job, sql, dest, flags, out)
    else:
        sql = "SELECT * FROM " + integer_wire_projection(
            "(" + sql + ")", stage["schema"]
        )
        rows = db.execute(
            f"COPY ({sql}) TO ? (FORMAT parquet, RETURN_STATS{flags})", [str(dest)]
        ).fetchall()
    remote = job.get("remote")
    rf_producers = job.get("rf_producers") or []
    rf_stats = (
        extract_task_key_stats(rows, rf_producers, stage["schema"])
        if rf_producers
        else None
    )
    rf_blooms = {}
    rf_bloom_seconds = 0.0
    if rf_producers and job.get("rf_bloom_words"):
        local_non_empty = [path for path, count, *_ in rows if count > 0]
        task_rows = sum(int(count) for _, count, *_ in rows)
        b_words = int(job["rf_bloom_words"])
        est_total_rows = task_rows * int(stage["tasks"])
        # Skip building worker Bloom sidecar if rows clearly exceed Bloom capacity (auto mode).
        skip_huge = (
            bool(job.get("rf_bloom_skip_huge")) and est_total_rows > b_words * 128
        )
        if local_non_empty and not skip_huge:
            bloom_t0 = time.monotonic()
            for prod in rf_producers:
                b_dest = out / f"rf_bloom_{prod['rf_id']}.parquet"
                b_size = build_worker_bloom(
                    db,
                    local_non_empty,
                    stage["schema"],
                    prod["keys"],
                    b_words,
                    b_dest,
                )
                rf_blooms[str(prod["rf_id"])] = {
                    "local": b_dest,
                    "words": b_words,
                    "bytes": b_size,
                }
            rf_bloom_seconds = time.monotonic() - bloom_t0
    upload_seconds = 0.0
    buckets = [[] for _ in range(stage["buckets"])]
    if store and len(rows) > 1:
        upload_start = time.monotonic()

        def upload_row(row):
            path, count, size, _, _, partition, _ = row
            bucket = (
                int(partition["__dd_bucket"])
                if keys
                else (task if stage["mode"] == "keep" else 0)
            )
            file = Path(path)
            key = remote["prefix"] + "/" + file.relative_to(job["root"]).as_posix()
            uploaded_url = store.upload(key, file)
            file.unlink()
            return bucket, dict(path=uploaded_url, rows=count, bytes=size)

        with ThreadPoolExecutor(max_workers=min(8, len(rows))) as pool:
            uploaded = list(pool.map(upload_row, rows))
        upload_seconds = time.monotonic() - upload_start
        for bucket, entry in uploaded:
            buckets[bucket].append(entry)
    else:
        for path, count, size, _, _, partition, _ in rows:
            bucket = (
                int(partition["__dd_bucket"])
                if keys
                else (task if stage["mode"] == "keep" else 0)
            )
            if store:
                file = Path(path)
                key = remote["prefix"] + "/" + file.relative_to(job["root"]).as_posix()
                upload_start = time.monotonic()
                path = store.upload(key, file)
                upload_seconds += time.monotonic() - upload_start
                file.unlink()
            buckets[bucket].append(dict(path=path, rows=count, bytes=size))
    published_blooms = {}
    for rf_id, b_info in rf_blooms.items():
        b_file = b_info["local"]
        if store:
            b_key = remote["prefix"] + "/" + b_file.relative_to(job["root"]).as_posix()
            b_up0 = time.monotonic()
            b_path = store.upload(b_key, b_file)
            upload_seconds += time.monotonic() - b_up0
            b_file.unlink()
        else:
            b_path = str(b_file)
        published_blooms[rf_id] = {
            "path": b_path,
            "words": b_info["words"],
            "bytes": b_info["bytes"],
        }
    if job.get("fault") == "before_commit":
        os._exit(74)
    after = resource.getrusage(resource.RUSAGE_SELF)
    data = dict(
        cpu=after.ru_utime + after.ru_stime - usage.ru_utime - usage.ru_stime,
        block_reads=after.ru_inblock - usage.ru_inblock,
        block_writes=after.ru_oublock - usage.ru_oublock,
        identity=job["identity"],
        settings=job.get("settings", {}),
        stage=stage["id"],
        task=task,
        attempt=attempt,
        schema=stage["schema"],
        buckets=buckets,
        inputs=job["inputs"],
        pid=os.getpid(),
        peak_rss_bytes=peak_rss_bytes(),
        started=start,
        finished=time.monotonic(),
    )
    if rf_stats is not None:
        data["rf_stats"] = rf_stats
    if published_blooms:
        data["rf_blooms"] = published_blooms
        data["rf_bloom_seconds"] = rf_bloom_seconds
    if job.get("attempt_tag"):
        data["attempt_tag"] = job["attempt_tag"]
    if "node" in job:
        data["node"] = job["node"]
        data["lease"] = job["lease"]
        data["worker_elapsed_seconds"] = data.pop("finished") - data.pop("started")
    if "probe_inputs" in job:
        data["samples"] = samples
    if store:
        data["upload_seconds"] = upload_seconds
        key = (
            remote["prefix"]
            + "/"
            + (base / "commit.json").relative_to(job["root"]).as_posix()
        )
        publish_start = time.monotonic()
        winner, created = store.commit(key, data)
        published = time.monotonic()
        if "node" not in job:
            commit(base / "commit.json", winner)
        # Client-side receipt is ephemeral. Recovery reads only the durable manifest.
        winner = dict(
            winner,
            manifest_request_seconds=published - publish_start,
            manifest_mirror_seconds=time.monotonic() - published,
        )
    else:
        winner, created = commit(base / "commit.json", data)
    if winner["identity"] != job["identity"]:
        raise ValueError("task manifest belongs to a different plan/input")
    if job.get("fault") == "lost_ack":
        os._exit(75)
    return winner, created


def worker_loop(pipe, cancel, threads, memory_mb, scratch):
    spill = Path(scratch) / f"spill-{os.getpid()}"
    db = engine(threads, memory_mb, spill)
    closed = threading.Event()
    db_lock = threading.Lock()

    def interrupt():
        cancel.wait()
        with db_lock:
            if not closed.is_set():
                db.interrupt()

    threading.Thread(target=interrupt, daemon=True).start()
    defaults = session_settings(db)
    active_settings = defaults
    pipe.send(("ready", os.getpid()))
    try:
        while True:
            job = pipe.recv()
            if job is None:
                return
            if job == "reset_engine":
                with db_lock:
                    db.close()
                    db = engine(threads, memory_mb, spill)
                active_settings = defaults
                pipe.send(("reset_engine", os.getpid(), peak_rss_bytes()))
                continue
            try:
                settings = {**defaults, **job.get("settings", {})}
                if settings != active_settings:
                    apply_settings(db, settings)
                    active_settings = settings
                winner, created = run_attempt(db, job)
                pipe.send(("ok", winner, created))
            except Exception as e:
                pipe.send(("error", type(e).__name__, str(e)))
    finally:
        with db_lock:
            closed.set()
            db.close()


def worker(pipe, cancel, threads, memory_mb, scratch):
    try:
        worker_loop(pipe, cancel, threads, memory_mb, scratch)
    finally:
        stats = resource.getrusage(resource.RUSAGE_SELF)
        metrics = dict(
            pid=os.getpid(),
            cpu=stats.ru_utime + stats.ru_stime,
            block_reads=stats.ru_inblock,
            block_writes=stats.ru_oublock,
        )
        (Path(scratch) / f"usage-{os.getpid()}.json").write_text(json.dumps(metrics))


class StopFlag:
    """One writer; a dead worker cannot strand another process in Event.set()."""

    def __init__(self, ctx):
        self.flag = ctx.RawValue("b", 0)

    def set(self):
        self.flag.value = 1

    def is_set(self):
        return bool(self.flag.value)

    def wait(self):
        while not self.is_set():
            time.sleep(0.02)


class Workers:
    def __init__(self, n, threads, memory_mb, scratch):
        if n < 1 or threads < n or memory_mb < n:
            raise ValueError("insufficient aggregate worker budget")
        self.ctx = mp.get_context("spawn")
        self.cancel = StopFlag(self.ctx)
        self.scratch = Path(scratch) / ("pool-" + uuid.uuid4().hex)
        self.scratch.mkdir(parents=True)
        self.usage = []
        self.pids = []
        self.args = (self.cancel, threads // n, memory_mb // n, str(self.scratch))
        self.slots = {}
        self.n = n
        for _ in range(n):
            self.spawn()

    def spawn(self):
        parent, child = self.ctx.Pipe()
        proc = self.ctx.Process(target=worker, args=(child, *self.args))
        proc.start()
        child.close()
        self.slots[parent] = proc
        self.pids.append(proc.pid)

    def start_all(self):
        pending = set(self.slots)
        end = time.monotonic() + 30
        while pending:
            active = wait(pending, timeout=max(0, end - time.monotonic()))
            if not active:
                raise TimeoutError("worker startup did not finish")
            for pipe in active:
                if pipe.recv()[0] != "ready":
                    raise RuntimeError("invalid startup response")
                pending.remove(pipe)
        self.idle = set(self.slots)

    def reset_engines(self):
        """Reset idle connections outside query timing, keeping each worker process alive."""
        pending = set(self.slots)
        for pipe in pending:
            pipe.send("reset_engine")
        peaks = {}
        end = time.monotonic() + 30
        while pending:
            active = wait(pending, timeout=max(0, end - time.monotonic()))
            if not active:
                raise TimeoutError("workers did not confirm engine reset")
            for pipe in active:
                message = pipe.recv()
                if message[0] == "ready":
                    continue  # A replacement worker can still have its startup event queued.
                if message[:2] != ("reset_engine", self.slots[pipe].pid):
                    raise RuntimeError("unexpected response during worker engine reset")
                peaks[str(message[1])] = message[2]
                pending.remove(pipe)
        self.idle = set(self.slots)
        return peaks

    def events(self, timeout):
        return wait(list(self.slots), timeout=timeout)

    def drop(self, pipe):
        proc = self.slots.pop(pipe)
        if proc.is_alive():
            proc.terminate()
        proc.join()
        pipe.close()

    def close(self):
        self.cancel.set()
        for pipe in self.slots:
            try:
                pipe.send(None)
            except (BrokenPipeError, OSError):
                pass
        for pipe, proc in list(self.slots.items()):
            proc.join(0.4)
            self.drop(pipe)
        self.usage = [
            json.loads(f.read_text()) for f in self.scratch.glob("usage-*.json")
        ]
        shutil.rmtree(self.scratch)


def execute(
    plan,
    pool,
    root,
    stop=None,
    fault=None,
    timeout=300,
    remote=None,
    race_clock=None,
    split_probe=False,
    exchange_codec=None,
    stage_probe_reads=False,
    rf_mode="auto",
    rf_semi_max_rows=2_000_000,
    rf_bloom_words=None,
    rf_max_bloom_fpr=0.65,
    aqe_broadcast_mb=8.0,
):
    """A task is runnable when every producer on each input edge has committed."""
    if not math.isfinite(timeout) or timeout <= 0:
        raise ValueError("task timeout must be positive and finite")
    if stage_probe_reads and not (remote and split_probe):
        raise ValueError("staged reads need a remote split probe")
    if exchange_codec not in (None, "SNAPPY", "ZSTD", "UNCOMPRESSED"):
        raise ValueError("unsupported exchange codec")
    if rf_mode not in RF_MODES:
        raise ValueError(f"unsupported rf_mode {rf_mode!r}")
    if split_probe:
        rf_mode = "off"
    network = getattr(pool, "network", False)
    coord_store = ObjectStore.from_remote(remote) if remote else None
    if network:
        if not remote:
            raise ValueError("network workers require shared object storage")
        base = coord_store.duckdb_url()
        if any(
            not path.startswith(base)
            for ref in plan["refs"]
            for path in ref.get("files", [])
        ):
            raise ValueError(
                "network workers require all input files in the shared bucket"
            )
    root = Path(root).resolve()
    root.mkdir(parents=True, exist_ok=False)
    identity = hashlib.sha256(json.dumps(plan, sort_keys=True).encode()).hexdigest()
    (root / "plan.json").write_text(json.dumps(plan, indent=2))
    run_id = uuid.uuid4().hex
    stages, refs = plan["stages"], plan["refs"]
    inputs = {
        s["id"]: sorted({int(i) for i in INPUT.findall(s["sql"])}) for s in stages
    }
    total_source_bytes = sum(
        sum(ref.get("sizes", {}).values())
        for ref in refs
        if "files" in ref and "sizes" in ref
    )
    bloom_words = (
        choose_bloom_words(rf_bloom_words, total_source_bytes, bool(remote))
        if rf_mode in ("bloom", "auto")
        else None
    )
    aqe_broadcast_bytes = (
        int(aqe_broadcast_mb * 1024 * 1024)
        if (rf_mode == "auto" and aqe_broadcast_mb and aqe_broadcast_mb > 0)
        else 0
    )

    # Filter RF consumers through a cycle check so stage scheduling is guaranteed acyclic.
    base_deps = {
        s["id"]: {refs[r]["stage"] for r in inputs[s["id"]] if "stage" in refs[r]}
        for s in stages
    }
    active_rf_consumers = {s["id"]: [] for s in stages}
    active_rf_deps = {s["id"]: set() for s in stages}
    if rf_mode != "off":

        def reaches(start_sid, target_sid):
            seen = set()
            stack = [start_sid]
            while stack:
                cur = stack.pop()
                if cur == target_sid:
                    return True
                if cur in seen:
                    continue
                seen.add(cur)
                stack.extend(base_deps[cur])
                stack.extend(active_rf_deps[cur])
            return False

        for s in stages:
            sid = s["id"]
            for cons in s.get("rf_consumers", []):
                bs = cons["build_stage"]
                if bs != sid and not reaches(bs, sid):
                    active_rf_consumers[sid].append(cons)
                    active_rf_deps[sid].add(bs)

    active_rf_producers = {s["id"]: [] for s in stages}
    if rf_mode != "off":
        needed_prods = {
            (c["build_stage"], c["rf_id"])
            for cons_list in active_rf_consumers.values()
            for c in cons_list
        }
        for s in stages:
            sid = s["id"]
            active_rf_producers[sid] = [
                p
                for p in s.get("rf_producers", [])
                if (sid, p["rf_id"]) in needed_prods
            ]

    jobs = {(s["id"], task) for s in stages for task in range(s["tasks"])}
    committed, attempts, ready, busy, trace = {}, {}, set(), {}, []
    completed = set()
    revoked_before_commit = set()
    rf_artifacts = {}
    rf_report = []
    aqe_broadcast_stages = set()
    aqe_broadcast_refs = set()
    coord_db = None
    coord_secrets = []
    # A reused pool has already emitted its ready messages in an earlier query.
    ready.update(getattr(pool, "idle", set()))

    def get_coord_db():
        nonlocal coord_db, coord_secrets
        if coord_db is None:
            spill_dir = root / "rf-coord-spill"
            spill_dir.mkdir(parents=True, exist_ok=True)
            coord_db = engine(min(8, os.cpu_count() or 4), 2048, spill_dir)
            if coord_store:
                coord_secrets = coord_store.configure_duckdb(coord_db)
        return coord_db

    def attempt_fields(key):
        if remote and remote.get("tag_attempts"):
            return {"attempt_tag": f"{run_id}/{key[0]}/{key[1]}/{attempts[key]}"}
        return {}

    def finalize_stage_rf(build_sid):
        prods = active_rf_producers.get(build_sid)
        if not prods:
            return
        stage_manifests = [
            committed[build_sid, t] for t in range(stages[build_sid]["tasks"])
        ]
        stage_schema = stages[build_sid]["schema"]
        type_by_name = {name: dtype for name, dtype in stage_schema}
        build_files = [
            f["path"]
            for m in stage_manifests
            for b in m["buckets"]
            for f in b
            if f["rows"] > 0
        ]
        for prod in prods:
            rf_id = prod["rf_id"]
            bkeys = prod["keys"]
            t0 = time.monotonic()
            merged = merge_key_stats(stage_manifests, bkeys)
            art = {
                "build_stage": build_sid,
                "rf_id": rf_id,
                "build_keys": bkeys,
                "build_rows": merged["rows"],
                "build_bytes": merged["bytes"],
                "build_nulls": merged["nulls"],
                "bounds": merged["bounds"],
                "tier": "minmax",
            }
            if merged["empty"]:
                art["tier"] = "empty"
            elif rf_mode == "minmax":
                art["tier"] = "minmax"
            elif rf_mode == "semi" or (
                rf_mode == "auto" and merged["rows"] <= rf_semi_max_rows
            ):
                if build_files:
                    if len(build_files) > 8:
                        dest = root / f"s={build_sid}" / f"rf_keys_{rf_id}.parquet"
                        dest.parent.mkdir(parents=True, exist_ok=True)
                        k_bytes = compact_semi_keys(
                            get_coord_db(), build_files, bkeys, stage_schema, dest
                        )
                        if coord_store:
                            k_key = (
                                remote["prefix"]
                                + "/"
                                + dest.relative_to(root).as_posix()
                            )
                            k_url = coord_store.upload(k_key, dest)
                            dest.unlink()
                        else:
                            k_url = str(dest)
                        art["semi_files"] = [k_url]
                        art["semi_key_idents"] = [
                            f'"__dd_rfk{i}"' for i in range(len(bkeys))
                        ]
                        art["semi_schema"] = [
                            [f"__dd_rfk{i}", type_by_name[unquote_ident(k)]]
                            for i, k in enumerate(bkeys)
                        ]
                        art["compacted_bytes"] = k_bytes
                    else:
                        art["semi_files"] = build_files
                        art["semi_key_idents"] = list(bkeys)
                        art["semi_schema"] = stage_schema
                    art["tier"] = "semi"
                else:
                    art["tier"] = "empty"
            elif rf_mode in ("bloom", "auto") and bloom_words:
                non_empty_tasks = [
                    m
                    for m in stage_manifests
                    if sum(f["rows"] for b in m["buckets"] for f in b) > 0
                ]
                bloom_paths = [
                    m["rf_blooms"][str(rf_id)]["path"]
                    for m in non_empty_tasks
                    if str(rf_id) in m.get("rf_blooms", {})
                ]
                if bloom_paths and len(bloom_paths) == len(non_empty_tasks):
                    dest = root / f"s={build_sid}" / f"rf_bloom_{rf_id}.parquet"
                    dest.parent.mkdir(parents=True, exist_ok=True)
                    b_meta = merge_bloom_files(
                        get_coord_db(), bloom_paths, dest, bloom_words
                    )
                    art["bloom_fill"] = b_meta["fill"]
                    art["bloom_pred_fpr"] = b_meta["pred_fpr"]
                    art["bloom_bytes"] = b_meta["bytes"]
                    if rf_mode == "auto" and b_meta["pred_fpr"] > rf_max_bloom_fpr:
                        dest.unlink(missing_ok=True)
                        art["tier"] = "minmax"
                        art["bloom_skipped"] = True
                    else:
                        if coord_store:
                            b_key = (
                                remote["prefix"]
                                + "/"
                                + dest.relative_to(root).as_posix()
                            )
                            b_url = coord_store.upload(b_key, dest)
                            dest.unlink()
                        else:
                            b_url = str(dest)
                        art["tier"] = "bloom"
                        art["bloom_path"] = b_url
                        art["bloom_words"] = bloom_words
                elif non_empty_tasks:
                    art["bloom_skipped"] = True
            if (
                aqe_broadcast_bytes > 0
                and art["tier"] != "empty"
                and merged["bytes"] <= aqe_broadcast_bytes
            ):
                aqe_broadcast_stages.add(build_sid)
                art["aqe_broadcast_promoted"] = True
            art["build_rf_seconds"] = round(time.monotonic() - t0, 4)
            rf_artifacts[(build_sid, rf_id)] = art
            rf_report.append(
                {
                    k: v
                    for k, v in art.items()
                    if k not in ("semi_files", "semi_schema", "bounds")
                }
                | {"bounds_cols": len(art["bounds"])}
            )

    def complete(key, data):
        committed[key] = data
        s, _ = key
        if all((s, t) in committed for t in range(stages[s]["tasks"])):
            completed.add(s)
            finalize_stage_rf(s)

    def describe(key):
        sid, tid = key
        bound, source_ids, size = {}, [], 0
        probe_inputs = {}
        probe_objects = {}
        for rid in inputs[sid]:
            ref = refs[rid]
            if "files" in ref:
                lanes = stages[sid]["tasks"]
                if ref.get("row_groups") and len(ref["files"]) == 1 and lanes > 1:
                    count = ref["row_groups"]
                    # Contiguous, disjoint ranges. The virtual group number pushes down into Parquet stats.
                    # Give earlier lanes the remainder so small dimension tables start immediately.
                    width, extra = divmod(count, lanes)
                    lo = tid * width + min(tid, extra)
                    hi = lo + width + (tid < extra)
                    path = ref["files"][0]
                    if lo == hi:
                        bound[rid] = files_sql([], ref["schema"])
                    else:
                        relation = files_sql([path], [], source=True)
                        bound[rid] = (
                            f"(SELECT * FROM {relation} WHERE "
                            f"file_row_group_number >= {lo} AND file_row_group_number < {hi})"
                        )
                        size += ref["sizes"][path] * (hi - lo) // count
                        source_ids.append(dict(path=path, first_group=lo, end_group=hi))
                    continue
                paths = ref["files"][tid::lanes]
                size += sum(
                    ref["sizes"][p] if "sizes" in ref else Path(p).stat().st_size
                    for p in paths
                )
                source_ids.extend(paths)
            else:
                upstream = ref["stage"]
                chunks = []
                is_bcast = bool(ref.get("broadcast")) or (rid in aqe_broadcast_refs)
                for t in range(stages[upstream]["tasks"]):
                    win = committed[upstream, t]
                    if is_bcast:
                        for bucket in win["buckets"]:
                            chunks.extend(bucket)
                    else:
                        chunks.extend(win["buckets"][tid])
                    source_ids.append(win["attempt"])
                size += sum(r["bytes"] for r in chunks)
                paths = [r["path"] for r in chunks]
            bound[rid] = files_sql(paths, ref["schema"], source="files" in ref)
            if split_probe and "stage" in ref:
                name = f"__dd_probe_input_{rid}"
                probe_inputs[name] = bound[rid]
                if stage_probe_reads:
                    probe_objects[name] = (chunks, ref["schema"])
                bound[rid] = name
        sql = INPUT.sub(lambda m: bound[int(m[1])], stages[sid]["sql"])
        stage_spec = stages[sid]
        rf_empty_sc = False
        cons_list = active_rf_consumers.get(sid) or []
        if cons_list:
            applied = []
            for cons in cons_list:
                art = rf_artifacts.get((cons["build_stage"], cons["rf_id"]))
                if not art:
                    continue
                if cons.get("allow_null_match") and art["build_nulls"] > 0:
                    continue
                bounds_list = [
                    art["bounds"].get(unquote_ident(bk)) for bk in cons["build_keys"]
                ]
                entry = {
                    "tier": art["tier"],
                    "probe_keys": cons["probe_keys"],
                    "bounds_list": bounds_list,
                }
                if art["tier"] == "semi":
                    entry["semi_files"] = art["semi_files"]
                    entry["semi_key_idents"] = art["semi_key_idents"]
                    entry["semi_schema"] = art["semi_schema"]
                elif art["tier"] == "bloom":
                    entry["bloom_path"] = art["bloom_path"]
                    entry["bloom_words"] = art["bloom_words"]
                applied.append(entry)
            sql, rf_empty_sc = wrap_probe_sql(sql, stage_spec["schema"], applied)
            # Dynamic AQE broadcast promotion: skip 16-way hash repartitioning when build
            # actually came out tiny (<= aqe_broadcast_bytes) and edge is eligible.
            if (
                not rf_empty_sc
                and len(cons_list) == 1
                and cons_list[0].get("aqe_broadcast_eligible")
                and cons_list[0]["build_stage"] in aqe_broadcast_stages
                and stage_spec["tasks"] == stage_spec["buckets"]
                and stage_spec["keys"]
            ):
                aqe_broadcast_refs.add(cons_list[0]["build_ref_id"])
                stage_spec = {
                    **stage_spec,
                    "keys": [],
                    "mode": "keep",
                    "buckets": stage_spec["tasks"],
                }
        prods = active_rf_producers.get(sid) or []
        return dict(
            **(
                {"probe_inputs": probe_inputs, "probe_objects": probe_objects}
                if split_probe
                else {}
            ),
            **(
                {
                    "rf_producers": prods,
                    "rf_bloom_words": bloom_words,
                    "rf_bloom_skip_huge": rf_mode == "auto",
                }
                if prods
                else {}
            ),
            **({"rf_empty_short_circuit": True} if rf_empty_sc else {}),
            identity=identity,
            settings=plan.get("settings", {}),
            root=str(root),
            stage=stage_spec,
            task=tid,
            sql=sql,
            inputs=source_ids,
            remote=remote,
            race_clock=race_clock,
            exchange_codec=exchange_codec if sid != last_id else None,
            roll_exchange=bool(remote) and sid != last_id,
        ), size

    retryable = {
        "IOException",
        "TransientObjectError",
        "RemoteDisconnected",
        "TimeoutError",
        "ConnectionResetError",
    }
    waiting = set(jobs)
    dispatch = {}
    startup_failures = 0
    last_id = stages[-1]["id"]
    try:
        while len(committed) < len(jobs):
            if stop and stop.is_set():
                raise InterruptedError("query cancelled")
            for key in list(waiting):
                if all(
                    "files" in refs[r] or refs[r]["stage"] in completed
                    for r in inputs[key[0]]
                ) and all(bs in completed for bs in active_rf_deps[key[0]]):
                    dispatch[key] = describe(key)
                    waiting.remove(key)
            while ready and dispatch:
                key = max(dispatch, key=lambda k: (dispatch[k][1], -k[0], -k[1]))
                job, _ = dispatch.pop(key)
                attempts[key] = attempts.get(key, 0) + 1
                if attempts[key] > 3:
                    raise RuntimeError(f"task {key} exhausted three attempts")
                if fault and key == tuple(fault[:2]) and attempts[key] == 1:
                    job["fault"] = fault[2]
                job.update(attempt_fields(key))
                pipe = ready.pop()
                busy[pipe] = (key, time.monotonic())
                try:
                    pipe.send(job)
                except (BrokenPipeError, ConnectionResetError):
                    # EOF on this same pipe drives normal manifest-based recovery.
                    pass
            for pipe in pool.events(0.1):
                try:
                    msg = pipe.recv()
                except (EOFError, ConnectionError):
                    msg = ("lost",)
                if msg[0] == "ready":
                    ready.add(pipe)
                    continue
                if msg[0] == "lost" and pipe not in busy:
                    ready.discard(pipe)
                    pool.drop(pipe)
                    startup_failures += 1
                    if startup_failures > 3 and not network:
                        raise RuntimeError(
                            "worker pool repeatedly failed before accepting a task"
                        )
                    pool.spawn()
                    continue
                key, start = busy.pop(pipe)
                trace.append(
                    dict(
                        stage=key[0],
                        task=key[1],
                        attempt=attempts[key],
                        **attempt_fields(key),
                        pid=pool.slots[pipe].pid,
                        **(
                            {"node": pipe.name, "instance": pipe.instance}
                            if network
                            else {}
                        ),
                        status=msg[0],
                        dispatch=start,
                        ack=time.monotonic(),
                    )
                )
                if msg[0] in ("ok", "committed", "lost") or (
                    network and msg[0] == "error"
                ):
                    data = msg[1] if msg[0] == "ok" else None
                    if msg[0] == "lost":
                        pool.drop(pipe)
                        pool.spawn()
                    else:
                        ready.add(pipe)
                    if msg[0] != "ok":
                        path = root / f"s={key[0]}" / f"t={key[1]}" / "commit.json"
                        if remote:
                            store = ObjectStore.from_remote(remote)
                            data = store.read_commit(
                                remote["prefix"]
                                + "/"
                                + path.relative_to(root).as_posix()
                            )
                        else:
                            data = (
                                json.loads(path.read_text()) if path.exists() else None
                            )
                    if network and msg[0] == "lost" and data is None and pipe.lease:
                        revoked_before_commit.add(pipe.lease)
                    if data is not None:
                        if (data["identity"], data["stage"], data["task"]) != (
                            identity,
                            *key,
                        ):
                            raise ValueError("invalid committed task identity")
                        if network:
                            task_url = store.duckdb_url(
                                f"{remote['prefix']}/s={key[0]}/t={key[1]}/a={data['attempt']}/"
                            )
                            if any(
                                not obj["path"].startswith(task_url)
                                for bucket in data["buckets"]
                                for obj in bucket
                            ) or any(
                                not b["path"].startswith(task_url)
                                for b in data.get("rf_blooms", {}).values()
                            ):
                                raise ValueError(
                                    "committed file is outside its shared task attempt"
                                )
                        if (
                            msg[0] == "committed"
                            and data["attempt"] == msg[1]
                            and msg[2] is not None
                        ):
                            data["manifest_request_seconds"] = msg[2]
                        complete(key, data)
                        startup_failures = 0
                    elif msg[0] == "committed":
                        raise RuntimeError("worker acknowledged a missing manifest")
                    elif msg[0] == "error" and msg[1] not in retryable:
                        raise RuntimeError(
                            f"stage {key[0]} task {key[1]} {msg[1]}: {msg[2]}"
                        )
                    else:
                        waiting.add(key)
                elif msg[1] in retryable:
                    ready.add(pipe)
                    waiting.add(key)
                else:
                    raise RuntimeError(
                        f"stage {key[0]} task {key[1]} {msg[1]}: {msg[2]}"
                    )
            for pipe, (key, start) in list(busy.items()):
                if time.monotonic() - start > timeout:
                    pool.slots[pipe].terminate()
    finally:
        if coord_db is not None:
            if coord_store and coord_secrets:
                coord_store.clear_duckdb(coord_db, coord_secrets)
            coord_db.close()
            shutil.rmtree(root / "rf-coord-spill", ignore_errors=True)
    assert not busy
    pool.idle = ready
    final = committed[last_id, 0]
    files = [r["path"] for r in final["buckets"][0]]
    orphan_bytes = 0
    for (sid, tid), data in committed.items():
        for attempt in (root / f"s={sid}" / f"t={tid}").glob("a=*"):
            if attempt.name != "a=" + data["attempt"]:
                orphan_bytes += sum(
                    p.stat().st_size for p in attempt.rglob("*") if p.is_file()
                )
                shutil.rmtree(attempt)
    report = dict(
        run_id=run_id,
        orphan_bytes=orphan_bytes,
        trace=trace,
        tasks=list(committed.values()),
        files=files,
        schema=final["schema"],
    )
    if rf_report:
        report["runtime_filters"] = rf_report
    if network:
        report["late_commits_after_loss"] = sum(
            data.get("lease") in revoked_before_commit for data in committed.values()
        )
    (root / "trace.json").write_text(json.dumps(report))
    return report
