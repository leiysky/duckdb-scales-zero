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
    if "probe_inputs" in job:
        rows, samples = split_copy(db, job, sql, dest, flags, out)
    else:
        sql = "SELECT * FROM " + integer_wire_projection(
            "(" + sql + ")", stage["schema"]
        )
        rows = db.execute(
            f"COPY ({sql}) TO ? (FORMAT parquet, RETURN_STATS{flags})", [str(dest)]
        ).fetchall()
    remote = job.get("remote")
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
):
    """A task is runnable when every producer on each input edge has committed."""
    if not math.isfinite(timeout) or timeout <= 0:
        raise ValueError("task timeout must be positive and finite")
    if stage_probe_reads and not (remote and split_probe):
        raise ValueError("staged reads need a remote split probe")
    if exchange_codec not in (None, "SNAPPY", "ZSTD", "UNCOMPRESSED"):
        raise ValueError("unsupported exchange codec")
    network = getattr(pool, "network", False)
    if network:
        if not remote:
            raise ValueError("network workers require shared object storage")
        base = ObjectStore.from_remote(remote).duckdb_url()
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
    jobs = {(s["id"], task) for s in stages for task in range(s["tasks"])}
    committed, attempts, ready, busy, trace = {}, {}, set(), {}, []
    completed = set()
    revoked_before_commit = set()
    # A reused pool has already emitted its ready messages in an earlier query.
    ready.update(getattr(pool, "idle", set()))

    def attempt_fields(key):
        if remote and remote.get("tag_attempts"):
            return {"attempt_tag": f"{run_id}/{key[0]}/{key[1]}/{attempts[key]}"}
        return {}

    def complete(key, data):
        committed[key] = data
        s, _ = key
        if all((s, t) in committed for t in range(stages[s]["tasks"])):
            completed.add(s)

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
                for t in range(stages[upstream]["tasks"]):
                    win = committed[upstream, t]
                    chunks.extend(win["buckets"][0 if ref.get("broadcast") else tid])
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
        return dict(
            **(
                {"probe_inputs": probe_inputs, "probe_objects": probe_objects}
                if split_probe
                else {}
            ),
            identity=identity,
            settings=plan.get("settings", {}),
            root=str(root),
            stage=stages[sid],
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
    while len(committed) < len(jobs):
        if stop and stop.is_set():
            raise InterruptedError("query cancelled")
        for key in list(waiting):
            if all(
                "files" in refs[r] or refs[r]["stage"] in completed
                for r in inputs[key[0]]
            ):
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
            if msg[0] in ("ok", "committed", "lost") or (network and msg[0] == "error"):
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
                            remote["prefix"] + "/" + path.relative_to(root).as_posix()
                        )
                    else:
                        data = json.loads(path.read_text()) if path.exists() else None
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
                raise RuntimeError(f"stage {key[0]} task {key[1]} {msg[1]}: {msg[2]}")
        for pipe, (key, start) in list(busy.items()):
            if time.monotonic() - start > timeout:
                pool.slots[pipe].terminate()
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
    if network:
        report["late_commits_after_loss"] = sum(
            data.get("lease") in revoked_before_commit for data in committed.values()
        )
    (root / "trace.json").write_text(json.dumps(report))
    return report
