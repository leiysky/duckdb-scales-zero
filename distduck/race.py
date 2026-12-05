"""First-complete query arbitration, with a separately cancellable local leg."""

import json
import multiprocessing as mp
import queue
import resource
import shutil
import threading
import time
from pathlib import Path

from .planner import Planner
from .runtime import StopFlag, Workers, engine, execute
from .storage import bind_snapshot, commit, integer_wire_projection


def process_usage():
    usage = resource.getrusage(resource.RUSAGE_SELF)
    return dict(
        cpu=usage.ru_utime + usage.ru_stime,
        block_reads=usage.ru_inblock,
        block_writes=usage.ru_oublock,
    )


def local_leg(pipe, stop, statement, tables, folder, threads, memory):
    path = Path(folder)
    started = time.monotonic()
    try:
        path.mkdir()
        db = engine(threads, memory, path / "spill")

        def interrupt():
            stop.wait()
            db.interrupt()

        threading.Thread(target=interrupt, daemon=True).start()
        bind_snapshot(db, tables)
        schema = [r[:2] for r in db.execute("DESCRIBE " + statement).fetchall()]
        if stop.is_set():
            raise InterruptedError()
        dest = path / "result.parquet"
        wire = integer_wire_projection(
            "(" + statement.rstrip().rstrip(";") + ")", schema
        )
        db.execute(
            "COPY (SELECT * FROM " + wire + ") TO ? (FORMAT parquet)", [str(dest)]
        )
        pipe.send(("local", dict(files=[str(dest)], schema=schema), None))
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
    statement, tables, root, workers, threads, memory, delay=3, timeout=300, stop=None
):
    if delay < 0 or timeout <= 0 or threads < workers + 1 or memory < 2 * workers:
        raise ValueError("invalid race delay or resource budget")
    root = Path(root).resolve()
    root.mkdir(parents=True, exist_ok=False)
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
        ),
    )
    events = queue.Queue()
    arm_usage = {}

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
        pool = None
        try:
            db = engine(1, max(32, memory // 8), root / "planner-spill")
            bind_snapshot(db, tables)
            plan = Planner(db, tables, workers).compile(statement)
            db.close()
            if dist_stop.is_set():
                raise InterruptedError()
            pool = Workers(workers, threads - local_threads, memory - memory // 2, root)
            data = execute(plan, pool, root / "distributed", dist_stop)
            events.put(("distributed", {k: data[k] for k in ("files", "schema")}, None))
        except Exception as e:
            events.put(("distributed", None, str(e)))
        finally:
            if pool:
                pool.close()
                arm_usage["distributed"] = dict(
                    workers=pool.usage, expected_pids=pool.pids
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
                commit(root / "result.json", dict(status=state))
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
                    commit(root / "result.json", dict(status="failed", errors=errors))
                    raise RuntimeError(errors)
                continue
            won, _ = commit(
                root / "result.json", dict(status="complete", arm=arm, **value)
            )
            committed_at = time.monotonic() - start
            break
    finally:
        local_stop.set()
        dist_stop.set()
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
    if loser_dir.exists():
        shutil.rmtree(loser_dir)
    record = dict(
        winner=won["arm"],
        delay=delay,
        distributed_start=started_dist,
        commit=committed_at,
        reaped=retired_at,
        loser_bytes=loser_bytes,
        usage=arm_usage,
        errors=errors,
    )
    (root / "race.json").write_text(json.dumps(record))
    return won, record
