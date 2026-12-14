"""First-complete query arbitration, with a separately cancellable local leg."""

import json
import math
import multiprocessing as mp
import queue
import resource
import shutil
import threading
import time
from pathlib import Path

from .ast import validate_query
from .objects import ObjectStore
from .planner import Planner
from .runtime import StopFlag, Workers, engine, execute, mark_work
from .storage import apply_settings, bind_snapshot, commit, integer_wire_projection


def process_usage():
    usage = resource.getrusage(resource.RUSAGE_SELF)
    return dict(
        cpu=usage.ru_utime + usage.ru_stime,
        block_reads=usage.ru_inblock,
        block_writes=usage.ru_oublock,
    )


def local_leg(
    pipe, stop, statement, tables, folder, threads, memory, remote=None, settings=None
):
    path = Path(folder)
    started = time.monotonic()
    try:
        path.mkdir()
        db = engine(threads, memory, path / "spill")
        apply_settings(db, settings or {})
        store = ObjectStore.from_remote(remote) if remote else None
        if store:
            store.configure_duckdb(db)

        def interrupt():
            stop.wait()
            db.interrupt()

        threading.Thread(target=interrupt, daemon=True).start()
        validate_query(db, statement)
        bind_snapshot(db, tables)
        schema = [r[:2] for r in db.execute("DESCRIBE " + statement).fetchall()]
        if stop.is_set():
            raise InterruptedError()
        dest = path / "result.parquet"
        wire = integer_wire_projection(
            "(" + statement.rstrip().rstrip(";") + ")", schema
        )
        mark_work(path / "work-start", time.monotonic())
        db.execute(
            "COPY (SELECT * FROM " + wire + ") TO ? (FORMAT parquet)", [str(dest)]
        )
        mark_work(path / "sql-end", time.monotonic())
        output = str(dest)
        if store:
            output = store.upload(remote["prefix"] + "/local/result.parquet", dest)
        mark_work(path / "work-end", time.monotonic())
        pipe.send(("local", dict(files=[output], schema=schema), None))
    except Exception as e:
        pipe.send(("local", None, str(e)))
    finally:
        pipe.send(
            (
                "usage",
                dict(**process_usage(), lifetime=time.monotonic() - started),
                None,
            )
        )
        pipe.close()


def race(
    statement,
    tables,
    root,
    workers,
    threads,
    memory,
    delay=3,
    timeout=300,
    stop=None,
    remote=None,
    task_timeout=300,
    pool_factory=Workers,
    settings=None,
):
    if (
        not all(map(math.isfinite, (delay, timeout, task_timeout)))
        or delay < 0
        or min(timeout, task_timeout) <= 0
        or threads < workers + 1
        or memory < 2 * workers
    ):
        raise ValueError("invalid race delay or resource budget")
    root = Path(root).resolve()
    root.mkdir(parents=True, exist_ok=False)
    store = ObjectStore.from_remote(remote) if remote else None

    def publish(record):
        if store:
            key = remote["prefix"] + "/result.json"
            winner, _ = store.commit(key, record)
            stamp = time.monotonic() - start
            commit(root / "result.json", dict(winner, object_manifest=store.url(key)))
            return winner, stamp
        winner, _ = commit(root / "result.json", record)
        return winner, time.monotonic() - start

    ctx = mp.get_context("spawn")
    local_stop = StopFlag(ctx)
    dist_stop = threading.Event()
    receiver, sender = ctx.Pipe(duplex=False)
    # Both paths together fit the query budget even while overlapping.
    local_threads = max(1, min(threads // 2, threads - workers))
    local = ctx.Process(
        target=local_leg,
        args=(
            sender,
            local_stop,
            statement,
            tables,
            root / "local",
            local_threads,
            memory // 2,
            remote,
            settings,
        ),
    )
    events = queue.Queue()
    arm_usage = {}
    network_pool = None

    def read_local():
        try:
            while True:
                arm, value, err = receiver.recv()
                if arm == "usage":
                    arm_usage["local"] = value
                    break
                events.put((arm, value, err))
        except (EOFError, ConnectionError, OSError):
            events.put(("local", None, "local process exited"))

    def distributed():
        nonlocal network_pool
        pool = None
        try:
            db = engine(1, max(32, memory // 8), root / "planner-spill")
            apply_settings(db, settings or {})
            if store:
                store.configure_duckdb(db)
            bind_snapshot(db, tables)
            plan = Planner(db, tables, workers).compile(statement)
            db.close()
            if dist_stop.is_set():
                raise InterruptedError()
            pool = pool_factory(
                workers, threads - local_threads, memory - memory // 2, root
            )
            if getattr(pool, "network", False):
                network_pool = pool
                pool.start_all(stop=dist_stop)
            exchange = (
                {**remote, "prefix": remote["prefix"] + "/distributed"}
                if remote
                else None
            )
            data = execute(
                plan,
                pool,
                root / "distributed",
                dist_stop,
                timeout=task_timeout,
                remote=exchange,
                race_clock=root / "distributed-work-start",
                exchange_codec="SNAPPY" if remote else None,
            )
            mark_work(root / "distributed-work-end", time.monotonic())
            events.put(("distributed", {k: data[k] for k in ("files", "schema")}, None))
        except Exception as e:
            events.put(("distributed", None, str(e)))
        finally:
            if pool:
                pool.close()
                arm_usage["distributed"] = dict(
                    workers=pool.usage,
                    expected_pids=pool.pids,
                    **(
                        {"unconfirmed_nodes": sorted(pool.unconfirmed)}
                        if getattr(pool, "network", False)
                        else {}
                    ),
                )

    start = time.monotonic()
    local.start()
    sender.close()
    reader = threading.Thread(target=read_local)
    reader.start()
    dist = None
    errors = {}
    started_dist = None
    won = None
    try:
        while True:
            now = time.monotonic()
            if (stop and stop.is_set()) or now - start >= timeout:
                state = "cancelled" if stop and stop.is_set() else "timed out"
                publish(dict(status=state))
                raise InterruptedError(state)
            overdue = now >= start + delay or "local" in errors
            # Drain a ready local completion before launching a new worker pool.
            try:
                arm, value, error = events.get_nowait()
            except queue.Empty:
                if dist is None and overdue:
                    started_dist = time.monotonic() - start
                    dist = threading.Thread(target=distributed)
                    dist.start()
                next_deadline = (
                    start + timeout
                    if dist is not None
                    else min(start + delay, start + timeout)
                )
                try:
                    arm, value, error = events.get(
                        timeout=max(0, min(0.05, next_deadline - time.monotonic()))
                    )
                except queue.Empty:
                    continue
            if error is not None:
                errors[arm] = error
                if len(errors) == 2:
                    publish(dict(status="failed", errors=errors))
                    raise RuntimeError(errors)
                continue
            won, committed_at = publish(dict(status="complete", arm=arm, **value))
            break
    finally:
        local_stop.set()
        dist_stop.set()
        if network_pool is not None:
            network_pool.retire()
        local.join(1)
        if local.is_alive():
            local.terminate()
            local.join()
        reader.join()
        receiver.close()
        if dist is not None:
            dist.join()
        retired_at = time.monotonic() - start
        if won is None:
            for name in ("local", "distributed"):
                if (root / name).exists():
                    shutil.rmtree(root / name)
    loser = "distributed" if won["arm"] == "local" else "local"
    loser_dir = root / loser
    loser_bytes = sum(p.stat().st_size for p in loser_dir.rglob("*") if p.is_file())

    def clock(path):
        return (
            float(path.read_text()) - start
            if path.is_file() and path.stat().st_size
            else None
        )

    clocks = {
        name: clock(root / path)
        for name, path in (
            ("local_work_start", "local/work-start"),
            ("local_work_end", "local/work-end"),
            ("local_sql_end", "local/sql-end"),
            ("distributed_work_start", "distributed-work-start"),
            ("distributed_work_end", "distributed-work-end"),
        )
    }
    # Bound overlap by the winner publication; do not count loser retirement.
    starts = [clocks["local_work_start"], clocks["distributed_work_start"]]
    ends = [clocks["local_sql_end"], clocks["distributed_work_end"], committed_at]
    overlap = (
        max(0, min(x for x in ends if x is not None) - max(starts))
        if all(x is not None for x in starts) and not errors
        else 0
    )
    if loser_dir.exists():
        shutil.rmtree(loser_dir)
    record = dict(
        winner=won["arm"],
        delay=delay,
        distributed_start=started_dist,
        commit=committed_at,
        reaped=retired_at,
        loser_bytes=loser_bytes,
        work_overlap_seconds=overlap,
        **clocks,
        usage=arm_usage,
        errors=errors,
    )
    if store and pool_factory is not Workers:
        if started_dist is None:
            record["overlap_observation"] = "not_launched"
        elif overlap > 0:
            record["overlap_observation"] = "confirmed_lower_bound"
        else:
            record["work_overlap_seconds"] = None
            record["overlap_observation"] = "unobserved"
        record["remote_retired_seconds"] = (
            network_pool.retired_at - start
            if network_pool and network_pool.retired_at is not None
            else None
        )
        prefix = remote["prefix"] + "/" + loser + "/"
        record["loser_stored_bytes_at_retirement"] = sum(
            size for _, size in store.objects(prefix)
        )
        record["retirement_confirmed"] = not arm_usage.get("distributed", {}).get(
            "unconfirmed_nodes"
        )
    (root / "race.json").write_text(json.dumps(record))
    return won, record
