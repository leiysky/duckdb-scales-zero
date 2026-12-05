import http.client
import tempfile
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from unittest.mock import patch

from distduck.objects import ObjectError, ObjectStore


class ObjectProtocol(unittest.TestCase):
    def test_concurrent_creates_and_lost_ack(self):
        store = ObjectStore("http://unused", "test")
        objects = {}
        lock = threading.Lock()

        def request(method, key, body=None, headers=None):
            if method == "GET":
                return objects[key]
            self.assertEqual(headers["If-None-Match"], "*")
            with lock:
                if key in objects:
                    raise ObjectError(412, key)
                objects[key] = body
                raise http.client.RemoteDisconnected("response lost after publication")

        with patch.object(ObjectStore, "request", side_effect=request):
            with ThreadPoolExecutor(8) as pool:
                results = list(
                    pool.map(lambda i: store.commit("winner", {"attempt": i}), range(8))
                )
        self.assertEqual(len({r["attempt"] for r, _ in results}), 1)
        self.assertEqual(len(objects), 1)

    def test_single_put(self):
        with tempfile.TemporaryDirectory() as root:
            p = Path(root) / "source"
            p.write_bytes(b"parquet bytes")

            def request(method, key, body, headers):
                self.assertEqual((method, key), ("PUT", "input/part 1"))
                self.assertEqual(body.read(), p.read_bytes())
                self.assertEqual(headers["Content-Length"], str(p.stat().st_size))

            with patch.object(ObjectStore, "request", side_effect=request):
                url = ObjectStore("http://unused", "test").upload("input/part 1", p)
                self.assertEqual(url, "http://unused/test/input/part%201")


if __name__ == "__main__":
    unittest.main()
