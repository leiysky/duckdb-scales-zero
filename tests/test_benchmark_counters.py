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
