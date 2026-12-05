import io
import json
import sys
import unittest
from pathlib import Path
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
