import gzip
import io
import json
import sys
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch
from urllib.parse import parse_qs, urlsplit

from distduck.objects import ObjectStore

with patch.object(
    sys, "path", [str(Path(__file__).resolve().parents[1] / "bench"), *sys.path]
):
    import remote_suite


class BenchmarkCounters(unittest.TestCase):
    def test_source_and_run_bytes_are_disjoint(self):
        store = ObjectStore("http://unused", "test")
        run = "runs/trial/warm"
        traffic = {}

        def get_stats(url, timeout):
            prefix = parse_qs(urlsplit(url).query)["prefix"][0]
            count = sum(v for k, v in traffic.items() if k.startswith(prefix))
            return io.BytesIO(json.dumps({"bytes": count}).encode())

        for source in ("", "/", "/frozen/sf100/"):
            with self.subTest(source=source):
                folder = source.strip("/")
                keys = [
                    "part +%.parquet",
                    "part +%.parquet.extra.parquet",
                    "orders/chunk.parquet",
                ]
                keys = [f"{folder}/{k}" if folder else k for k in keys]
                tables = {str(i): {"files": [store.url(k)]} for i, k in enumerate(keys)}
                traffic.clear()

                with patch.object(remote_suite, "urlopen", side_effect=get_stats):
                    before = remote_suite.counters(store, tables, source, run)
                    traffic.update(zip(keys, (13, 7, 23)))
                    traffic[run + "/exchange.parquet"] = 101
                    traffic["runs/another-trial/result.json"] = 67
                    after = remote_suite.counters(store, tables, source, run)

                if folder:
                    self.assertEqual(
                        after["source"]["bytes"] - before["source"]["bytes"], 43
                    )
                else:
                    source_bytes = sum(
                        row["bytes"] - before["source_by_prefix"][prefix]["bytes"]
                        for prefix, row in after["source_by_prefix"].items()
                    )
                    self.assertEqual(source_bytes, 43)
                self.assertEqual(after["run"]["bytes"] - before["run"]["bytes"], 101)

    def test_unconfirmed_network_race_retains_run_prefix(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "oracle").mkdir()
            (root / "oracle" / "Q01.json.gz").write_bytes(gzip.compress(b"[[17]]"))
            parquet = root / "result.parquet"
            with remote_suite.engine(1, 128, root / "scratch") as db:
                db.execute(
                    "COPY (SELECT 17 AS answer) TO ? (FORMAT parquet)", [str(parquet)]
                )
            a = SimpleNamespace(
                out=root,
                kit=root,
                threads=4,
                memory_mb=256,
                input_prefix="input",
                listen="127.0.0.1:0",
                token_file=root / "token",
                tls_cert=None,
                tls_key=None,
                heartbeat_timeout=1,
                connect_timeout=5,
                timeout=5,
                task_timeout=5,
                latency_ms=0,
                read_cap_mib_s=0,
                write_cap_mib_s=0,
                bandwidth_scope="aggregate",
            )
            result = {"files": [str(parquet)], "schema": [["answer", "INTEGER"]]}
            metrics = {"winner": "local", "retirement_confirmed": False}
            store = ObjectStore("http://unused", "test")
            with (
                patch.object(remote_suite, "race", return_value=(result, metrics)),
                patch.object(remote_suite, "counters", return_value={}),
                patch.object(ObjectStore, "objects", return_value=[]),
                patch.object(remote_suite, "remove_run") as remove,
            ):
                remote_suite.run_case(
                    a,
                    store,
                    {},
                    0,
                    "Q01",
                    "SELECT 17 AS answer",
                    2,
                    "race-1",
                    {"Q01": 0},
                )
            remove.assert_not_called()
            record = json.loads((root / "trials.jsonl").read_text())
            deferred = json.loads((root / "deferred-cleanup.jsonl").read_text())
            self.assertEqual(deferred["retained_phases"], [record["run_prefix"]])

    def test_cgroup_without_peak_keeps_other_counters(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            for name, value in {
                "memory.current": "42",
                "memory.max": "100",
                "memory.swap.max": "0",
                "memory.events": "oom_kill 1",
                "memory.stat": "anon 30\nfile 12",
            }.items():
                (root / name).write_text(value)
            sample = remote_suite.memory_observation(root, root)
            self.assertIsNone(sample["memory.peak"])
            self.assertEqual(sample["memory.events"]["oom_kill"], 1)
            self.assertEqual(sample["memory.current"], "42")
            self.assertEqual(sample["memory.stat"], {"anon": 30, "file": 12})

    def test_remaining_objects_recorded_before_cleanup_failure(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "oracle").mkdir()
            (root / "oracle/Q01.json.gz").write_bytes(gzip.compress(b"[[17]]"))
            args = SimpleNamespace(
                out=root,
                kit=root,
                threads=1,
                memory_mb=128,
                input_prefix="input",
                latency_ms=0,
                read_cap_mib_s=None,
                write_cap_mib_s=None,
                bandwidth_scope="unlimited",
            )
            store = ObjectStore("http://unused", "test")
            with (
                patch.object(remote_suite, "counters", return_value={"requests": 0}),
                patch.object(
                    remote_suite, "remove_run", return_value={"objects": 0, "bytes": 0}
                ),
                patch.object(ObjectStore, "objects", return_value=[("leftover", 7)]),
                self.assertRaisesRegex(RuntimeError, "prefix still contains objects"),
            ):
                remote_suite.run_case(
                    args, store, {}, 0, "Q01", "SELECT 17", 1, "single", {}
                )
            record = json.loads((root / "trials.jsonl").read_text())
            self.assertTrue(record["verified"])
            self.assertEqual(record["cleanup"]["remaining_objects"], 1)
            self.assertIn("prefix still contains objects", record["cleanup"]["error"])
            self.assertIn("after", record["cleanup"])
            self.assertEqual(record["phase"], "first")
