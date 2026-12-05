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

from distduck.network import ControlServer, NetworkWorkers
from distduck.race import local_leg, race
from distduck.runtime import execute


def local_after_remote_upload(pipe, stop, sql, tables, folder, *args):
    marker = Path(folder).parents[1] / "remote-upload"
    deadline = time.monotonic() + 10
    while not marker.exists() and time.monotonic() < deadline:
        time.sleep(0.01)
    local_leg(pipe, stop, sql, tables, folder, *args)


class Objects(BaseHTTPRequestHandler):
    """Only the PUT and manifest GET used by this one-stage fixture."""

    def log_message(self, *_):
        pass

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
        self.send_response(200 if data is not None else 404)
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
                ]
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

    def test_heartbeats_during_slow_task(self):
        self.store.put_barrier = lambda _: time.sleep(1.8)
        result = self.run_query()
        self.answer(result)
        self.assertEqual([r["status"] for r in result["trace"]], ["committed"])
        self.assertEqual(len(self.connections), 2)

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
