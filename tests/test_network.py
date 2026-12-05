import json
import os
import secrets
import signal
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from unittest.mock import patch
from xml.etree import ElementTree
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, unquote, urlsplit

import duckdb

from distduck.network import ControlHandler, ControlServer, NetworkWorkers
from distduck.objects import ObjectError, ObjectStore
from distduck.planner import Planner
from distduck.race import local_leg, race
from distduck.runtime import Workers, execute
from distduck.storage import apply_settings, session_settings


def local_after_remote_upload(pipe, stop, sql, tables, folder, *args):
    marker = Path(folder).parents[1] / "remote-upload"
    deadline = time.monotonic() + 10
    while not marker.exists() and time.monotonic() < deadline:
        time.sleep(0.01)
    local_leg(pipe, stop, sql, tables, folder, *args)


class Objects(BaseHTTPRequestHandler):
    """In-memory objects with Range reads and conditional manifest creation."""

    def log_message(self, *_):
        pass

    def do_HEAD(self):
        data = self.server.objects.get(unquote(self.path))
        self.send_response(200 if data is not None else 404)
        self.send_header("Content-Length", str(len(data or b"")))
        self.end_headers()

    def do_PUT(self):
        store = self.server
        body = self.rfile.read(int(self.headers["Content-Length"]))
        status = 200
        with store.lock:
            if (
                self.headers.get("If-None-Match") == "*"
                and unquote(self.path) in store.objects
            ):
                status = 412
                store.conflicts += 1
            else:
                store.objects[unquote(self.path)] = body
                store.writes.append((time.monotonic(), unquote(self.path), len(body)))
        if self.path.endswith(".parquet"):
            store.put_barrier(self.path)
        self.send_response(status)
        self.end_headers()

    def do_GET(self):
        with self.server.lock:
            query = parse_qs(urlsplit(self.path).query)
            if "list-type" in query:
                root = ElementTree.Element("ListBucketResult")
                prefix = "/bench/" + query["prefix"][0]
                for path, body in self.server.objects.items():
                    if path.startswith(prefix):
                        item = ElementTree.SubElement(root, "Contents")
                        ElementTree.SubElement(item, "Key").text = path.removeprefix(
                            "/bench/"
                        )
                        ElementTree.SubElement(item, "Size").text = str(len(body))
                data = ElementTree.tostring(root)
            else:
                data = self.server.objects.get(unquote(self.path))
        if data is not None and self.headers.get("Range"):
            first, last = self.headers["Range"].removeprefix("bytes=").split("-")
            start, end = int(first), int(last) if last else len(data) - 1
            self.send_response(206)
            self.send_header("Content-Range", f"bytes {start}-{end}/{len(data)}")
            data = data[start : end + 1]
        else:
            self.send_response(200 if data is not None else 404)
        self.send_header("Content-Length", str(len(data or b"")))
        self.end_headers()
        if data is not None:
            self.wfile.write(data)


class NetworkExecution(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        store = ThreadingHTTPServer(("127.0.0.1", 0), Objects)
        self.store = store
        store.writes = []
        store.objects, store.lock, store.conflicts = {}, threading.Lock(), 0
        store.put_barrier = lambda path: None
        t = threading.Thread(target=store.serve_forever, daemon=True)
        t.start()
        self.addCleanup(store.server_close)
        self.addCleanup(store.shutdown)
        self.remote = {
            "endpoint": f"http://127.0.0.1:{store.server_port}",
            "bucket": "bench",
            "prefix": "runs/test",
        }
        token = self.root / "token"
        token.write_text(secrets.token_hex(32))
        self.connections = []
        accept = ControlServer.get_request

        def track_accept(server):
            conn, peer = accept(server)
            self.connections.append(peer)
            return conn, peer

        self.enterContext(patch.object(ControlServer, "get_request", track_accept))
        self.pool = NetworkWorkers(
            2,
            2,
            256,
            listen="127.0.0.1:0",
            token_file=token,
            heartbeat_timeout=0.8,
            connect_timeout=10,
        )
        self.addCleanup(self.pool.close)
        self.daemons = {}
        for name in ("first", "second"):
            proc = subprocess.Popen(
                [
                    sys.executable,
                    "-c",
                    "from distduck.network import worker_main; worker_main()",
                    f"http://127.0.0.1:{self.pool.server.server_port}",
                    "--token-file",
                    str(token),
                    "--name",
                    name,
                    "--threads",
                    "1",
                    "--memory-mb",
                    "128",
                    "--scratch",
                    str(self.root / name),
                ],
                env=dict(
                    os.environ,
                    TZ="Asia/Shanghai" if name == "first" else "America/Los_Angeles",
                ),
            )
            self.daemons[name] = proc
        self.addCleanup(self.stop_daemons)
        self.pool.start_all()
        self.plan = {
            "refs": [],
            "stages": [
                dict(
                    id=0,
                    tasks=1,
                    mode="hash",
                    buckets=1,
                    keys=[],
                    schema=[["answer", "INTEGER"]],
                    sql="SELECT 17 AS answer",
                )
            ],
        }

    def stop_daemons(self):
        for proc in self.daemons.values():
            if proc.poll() is None:
                proc.kill()
            proc.wait(3)

    def run_query(self):
        return execute(
            self.plan, self.pool, self.root / "query", remote=self.remote, timeout=15
        )

    def answer(self, result):
        path = self.root / "answer.parquet"
        path.write_bytes(self.store.objects[unquote(urlsplit(result["files"][0]).path)])
        with duckdb.connect() as db:
            self.assertEqual(
                db.execute("FROM read_parquet(?)", [str(path)]).fetchall(), [(17,)]
            )

    def test_benchmark_worker_tags_and_phase_reset(self):
        with duckdb.connect() as db:
            path = self.root / "source.parquet"
            db.execute(
                "COPY (SELECT 17::INT AS answer) TO ? (FORMAT parquet)", [str(path)]
            )
        seen = []

        def observe(handler, *_):
            seen.append(
                (
                    handler.command,
                    handler.path,
                    handler.headers.get("Range"),
                    handler.headers.get("If-None-Match"),
                    handler.headers.get("x-goose-attempt"),
                )
            )

        self.enterContext(patch.object(Objects, "log_request", observe))
        source = "/bench/input/source.parquet"
        self.store.objects[source] = path.read_bytes()
        store = ObjectStore(self.remote["endpoint"], "bench")
        self.plan["refs"] = [
            dict(
                files=[store.url("input/source.parquet")],
                sizes={store.url("input/source.parquet"): path.stat().st_size},
                schema=[["answer", "INTEGER"]],
            )
        ]
        self.plan["stages"][0]["sql"] = "SELECT * FROM __dd_input_0__"
        pool = Workers(1, 1, 128, self.root)
        self.addCleanup(pool.close)
        pool.start_all()
        tags = set()
        for phase in ("first", "warm"):
            seen.clear()
            result = execute(
                self.plan,
                pool,
                self.root / ("query-" + phase),
                remote=dict(self.remote, prefix="runs/" + phase, tag_attempts=True),
            )
            tag = result["trace"][0]["attempt_tag"]
            self.assertNotIn(tag, tags)
            tags.add(tag)
            self.assertEqual(tag, result["run_id"] + "/0/0/1")
            self.assertEqual(result["tasks"][0]["attempt_tag"], tag)
            self.assertTrue(
                any(m == "GET" and p == source and r for m, p, r, _, _ in seen)
            )
            self.assertTrue(any(m == "PUT" and c == "*" for m, _, _, c, _ in seen))
            self.assertTrue(all(t == tag for _, _, _, _, t in seen), seen)
            self.assertEqual(set(pool.reset_engines()), {str(pool.pids[0])})
            self.answer(result)

        seen.clear()
        result = execute(
            self.plan,
            pool,
            self.root / "recovery",
            fault=(0, 0, "before_commit"),
            remote=dict(self.remote, prefix="runs/recovery", tag_attempts=True),
        )
        trace = result["trace"]
        self.assertEqual(
            [(e["attempt"], e["status"]) for e in trace], [(1, "lost"), (2, "ok")]
        )
        self.assertEqual(
            {t for method, p, r, _, t in seen if method == "GET" and p == source and r},
            {e["attempt_tag"] for e in trace},
        )
        self.assertEqual(result["tasks"][0]["attempt_tag"], trace[1]["attempt_tag"])
        self.assertTrue(
            any(t is None and p.endswith("/commit.json") for _, p, _, _, t in seen)
        )

    def test_heartbeats_during_slow_task(self):
        self.store.put_barrier = lambda _: time.sleep(1.8)
        result = self.run_query()
        self.answer(result)
        self.assertEqual([r["status"] for r in result["trace"]], ["committed"])
        self.assertEqual(len(self.connections), 2)

    def test_coordinator_settings_on_both_daemons_and_local_workers(self):
        settings = dict(
            TimeZone="UTC",
            Calendar="gregorian",
            default_order="DESC",
            default_null_order="NULLS_FIRST",
            default_collation="nocase",
        )
        settings.update(
            integer_division=True,
            ieee_floating_point_ops=False,
            error_on_division_by_zero=False,
            warnings_as_errors=True,
            binary_as_string=True,
        )
        sql = """SELECT i, instant::DATE AS day, 7 / i AS quotient,
                        TRY(1::DOUBLE / (i-1)) AS ratio
                 FROM (VALUES (1, TIMESTAMPTZ '2026-01-01 00:30:00+00'),
                              (2, TIMESTAMPTZ '2026-01-01 18:30:00+00')) AS t(i,instant)
                 ORDER BY i ASC"""
        with duckdb.connect() as coordinator:
            apply_settings(coordinator, settings)
            settings = session_settings(coordinator)
            expected = coordinator.execute(sql).fetchall()
            plan = Planner(coordinator, {}, 2).compile(sql)
        # Run the compiled, row-dependent expression on each registered slot.
        self.assertEqual(len(plan["stages"]), 1)
        plan["stages"][0].update(tasks=2, buckets=2, mode="keep")
        self.assertEqual(plan["settings"], settings)
        local = Workers(2, 2, 256, self.root)
        self.addCleanup(local.close)
        local.start_all()
        for pool, folder, remote, propagated in [
            (local, "local-query", None, settings),
            (self.pool, "remote-query", self.remote, settings),
            (self.pool, "control", dict(self.remote, prefix="runs/control"), {}),
        ]:
            result = execute(
                dict(plan, settings=propagated),
                pool,
                self.root / folder,
                remote=remote,
                timeout=15,
            )
            self.assertEqual(len(result["tasks"]), 2)
            if remote:
                self.assertEqual(
                    {t["node"] for t in result["tasks"]}, set(self.daemons)
                )
            for task in result["tasks"]:
                if remote:
                    key = f"/bench/{remote['prefix']}/s=0/t={task['task']}/commit.json"
                    manifest = json.loads(self.store.objects[key])
                else:
                    manifest = json.loads(
                        (
                            self.root
                            / folder
                            / "s=0"
                            / f"t={task['task']}"
                            / "commit.json"
                        ).read_text()
                    )
                self.assertEqual(manifest["settings"], propagated)
                path = manifest["buckets"][task["task"]][0]["path"]
                if remote:
                    body = self.store.objects[unquote(urlsplit(path).path)]
                    path = self.root / "dates.parquet"
                    path.write_bytes(body)
                with duckdb.connect() as reader:
                    rows = reader.execute(
                        "FROM read_parquet(?, hive_partitioning=false)", [str(path)]
                    ).fetchall()
                if propagated:
                    self.assertEqual(rows, expected)
                else:
                    # Without propagation, each daemon crosses a different UTC date boundary.
                    changes = [
                        i
                        for i, (row, ref) in enumerate(zip(rows, expected))
                        if row[1] != ref[1]
                    ]
                    self.assertEqual(changes, [1] if task["node"] == "first" else [0])

    def test_reconnect_after_short_control_response(self):
        truncated = threading.Event()
        send_header = ControlHandler.send_header

        def truncate_once(handler, key, value):
            if key == "Content-Length" and not truncated.is_set():
                truncated.set()
                handler.close_connection = True
                value = str(int(value) + 1)
            send_header(handler, key, value)

        with patch.object(ControlHandler, "send_header", truncate_once):
            self.assertTrue(truncated.wait(3))
            deadline = time.monotonic() + 3
            while len(self.connections) < 3 and time.monotonic() < deadline:
                time.sleep(0.01)
        self.assertGreaterEqual(len(self.connections), 3)
        self.assertTrue(all(p.poll() is None for p in self.daemons.values()))
        self.answer(self.run_query())

    def test_manifest_read_retries_without_reassigning_task(self):
        request = ObjectStore.request
        reads = []

        def fail_first(store, method, key, *args, **kwargs):
            if method == "GET" and key.endswith("commit.json"):
                reads.append(key)
                if len(reads) == 1:
                    raise ObjectError(503, key)
            return request(store, method, key, *args, **kwargs)

        with patch.object(ObjectStore, "request", fail_first):
            result = self.run_query()
        self.answer(result)
        self.assertEqual(len(reads), 2)
        self.assertEqual([r["attempt"] for r in result["trace"]], [1])

    def test_oversized_dispatch_leaves_workers_available(self):
        plan = {
            **self.plan,
            "stages": [
                {
                    **self.plan["stages"][0],
                    "sql": "SELECT 17 AS answer /*" + "x" * 8192 + "*/",
                }
            ],
        }
        with patch("distduck.network.MAX_MESSAGE", 4096):
            with self.assertRaisesRegex(ValueError, "control message exceeds"):
                execute(plan, self.pool, self.root / "oversize", remote=self.remote)
        self.answer(self.run_query())
        self.assertTrue(all(p.poll() is None for p in self.daemons.values()))

    def test_cancelled_network_race_mirrors_terminal_status(self):
        stop = threading.Event()
        stop.set()
        folder = self.root / "cancelled"
        with self.assertRaises(InterruptedError):
            race(
                "SELECT 17",
                {},
                folder,
                2,
                4,
                512,
                stop=stop,
                remote=self.remote,
                pool_factory=lambda *args: self.pool,
            )
        status = json.loads((folder / "result.json").read_text())
        self.assertEqual(
            status.pop("object_manifest"),
            self.remote["endpoint"] + "/bench/runs/test/result.json",
        )
        self.assertEqual(status, {"status": "cancelled"})
        self.assertEqual(
            json.loads(self.store.objects["/bench/runs/test/result.json"]), status
        )

    def fail_node(self, pause):
        first_put, retry_put = threading.Event(), threading.Event()
        release_old, release_retry = threading.Event(), threading.Event()

        def barrier(_):
            with self.store.lock:
                old = not first_put.is_set()
                (first_put if old else retry_put).set()
            (release_old if old else release_retry).wait(10)

        self.store.put_barrier = barrier
        with ThreadPoolExecutor(1) as executor:
            future = executor.submit(self.run_query)
            try:
                self.assertTrue(first_put.wait(6))
                with self.pool.condition:
                    old_slot = next(s for s in self.pool.nodes.values() if s.lease)
                daemon = self.daemons[old_slot.name]
                os.kill(daemon.pid, signal.SIGSTOP if pause else signal.SIGKILL)
                self.assertTrue(retry_put.wait(6))
                release_old.set()
                if pause:
                    # The lease is gone, but its child can still win the durable CAS.
                    deadline = time.monotonic() + 5
                    key = "/bench/runs/test/s=0/t=0/commit.json"
                    while key not in self.store.objects and time.monotonic() < deadline:
                        time.sleep(0.01)
                    self.assertEqual(
                        json.loads(self.store.objects[key])["node"], old_slot.name
                    )
                    os.kill(daemon.pid, signal.SIGCONT)
                release_retry.set()
                result = future.result(8)
            finally:
                release_old.set()
                release_retry.set()
        self.answer(result)
        self.assertEqual([r["attempt"] for r in result["trace"]], [1, 2])
        self.assertEqual(len({r["node"] for r in result["trace"]}), 2)
        self.assertEqual(result["tasks"][0]["node"] == old_slot.name, pause)
        self.assertEqual(self.store.conflicts, int(pause))
        self.assertEqual("manifest_request_seconds" in result["tasks"][0], not pause)
        self.assertEqual(result["late_commits_after_loss"], int(pause))

    def test_reassign_after_node_death(self):
        self.fail_node(False)

    def test_revoked_attempt_wins_durable_manifest(self):
        self.fail_node(True)

    def test_race_cancels_running_remote_child(self):
        release = threading.Event()

        def barrier(key):
            if "/distributed/" in key:
                # Hold the upload acknowledgement while the local leg wins.
                (self.root / "remote-upload").touch()
                release.wait(12)

        self.store.put_barrier = barrier
        try:
            with patch("distduck.race.local_leg", local_after_remote_upload):
                result, metrics = race(
                    "SELECT 17 AS answer",
                    {},
                    self.root / "race",
                    2,
                    4,
                    512,
                    delay=0,
                    remote=self.remote,
                    pool_factory=lambda *args: self.pool,
                )
        finally:
            release.set()
        self.assertEqual(result["arm"], "local")
        self.answer(result)
        self.assertTrue(metrics["retirement_confirmed"])
        self.assertGreaterEqual(metrics["remote_retired_seconds"], metrics["commit"])
        self.assertGreater(metrics["loser_stored_bytes_at_retirement"], 0)
        with self.store.lock:
            commit_time = next(
                t for t, k, _ in self.store.writes if k.endswith("/result.json")
            )
            self.assertEqual(
                sum(
                    n
                    for t, k, n in self.store.writes
                    if "/distributed/" in k and t > commit_time
                ),
                0,
            )
        for folder in self.daemons:
            self.assertEqual(list((self.root / folder).iterdir()), [])

    def test_recover_committed_remote_task_after_lost_ack(self):
        result = execute(
            self.plan,
            self.pool,
            self.root / "lost-ack",
            remote=self.remote,
            timeout=15,
            fault=(0, 0, "lost_ack"),
        )
        self.answer(result)
        self.assertEqual([r["attempt"] for r in result["trace"]], [1])
        self.assertEqual(self.store.conflicts, 0)
