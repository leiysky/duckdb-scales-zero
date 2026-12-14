import http.client
import io
import tempfile
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import patch
from urllib.parse import urlsplit

from distduck.objects import (
    EMPTY_SHA256,
    ObjectError,
    ObjectStore,
    TransientObjectError,
    is_loopback_endpoint,
)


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

        with (
            patch.object(ObjectStore, "request", side_effect=request),
            ThreadPoolExecutor(8) as pool,
        ):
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

    def test_upload_retries_transient_errors_and_reopens_stream(self):
        with tempfile.TemporaryDirectory() as root:
            p = Path(root) / "part.parquet"
            p.write_bytes(b"0123456789abcdef")
            calls = []

            def request(method, key, body, headers):
                payload = body.read()
                calls.append(payload)
                if len(calls) == 1:
                    raise TransientObjectError(503, key)
                if len(calls) == 2:
                    raise TransientObjectError(429, key)
                return b""

            with patch.object(ObjectStore, "request", side_effect=request):
                url = ObjectStore("http://127.0.0.1:9000", "b").upload("k/p.parquet", p)
            self.assertEqual(url, "http://127.0.0.1:9000/b/k/p.parquet")
            self.assertEqual(calls, [b"0123456789abcdef"] * 3)

            # Non-transient 403 must fail immediately without retrying.
            fail_calls = 0

            def deny(method, key, body, headers):
                nonlocal fail_calls
                fail_calls += 1
                raise ObjectError(403, key)

            with (
                patch.object(ObjectStore, "request", side_effect=deny),
                self.assertRaises(ObjectError),
            ):
                ObjectStore("http://127.0.0.1:9000", "b").upload("k/p.parquet", p)
            self.assertEqual(fail_calls, 1)

    def test_sigv4_signing_and_streaming_payload(self):
        store = ObjectStore(
            "https://s3.us-east-1.amazonaws.com",
            "my-bucket",
            access_key="AKIAIOSFODNN7EXAMPLE",
            secret_key="wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
            session_token="SESSIONTOKEN123",
            region="us-east-1",
        )
        now = datetime(2026, 12, 14, 6, 0, 0, tzinfo=UTC)
        url = urlsplit(store.url("prefix/file.parquet"))

        # Empty GET with query params uses EMPTY_SHA256 and deterministic signature.
        h1 = store.sign_headers(
            "GET",
            url,
            {},
            {"prefix": "prefix/", "list-type": "2"},
            None,
            now=now,
        )
        h2 = store.sign_headers(
            "GET",
            url,
            {},
            {"list-type": "2", "prefix": "prefix/"},
            None,
            now=now,
        )
        self.assertEqual(h1, h2)
        self.assertEqual(h1["x-amz-content-sha256"], EMPTY_SHA256)
        self.assertEqual(h1["x-amz-date"], "20261214T060000Z")
        self.assertEqual(h1["x-amz-security-token"], "SESSIONTOKEN123")
        self.assertTrue(
            h1["Authorization"].startswith(
                "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20261214/us-east-1/s3/aws4_request, "
                "SignedHeaders=host;x-amz-content-sha256;x-amz-date;x-amz-security-token, "
                "Signature="
            )
        )
        sig = h1["Authorization"].rsplit("Signature=", 1)[1]
        self.assertEqual(len(sig), 64)

        # File-like PUT stream uses UNSIGNED-PAYLOAD.
        h_put = store.sign_headers(
            "PUT",
            url,
            {"Content-Length": "5"},
            None,
            io.BytesIO(b"hello"),
            now=now,
        )
        self.assertEqual(h_put["x-amz-content-sha256"], "UNSIGNED-PAYLOAD")

        # Anonymous store leaves headers untouched.
        anon = ObjectStore("http://127.0.0.1:19000", "bench")
        self.assertEqual(
            anon.sign_headers("GET", url, {"X-Test": "1"}, None, None, now=now),
            {"X-Test": "1"},
        )
        self.assertTrue(is_loopback_endpoint("http://127.0.0.1:19000"))
        self.assertFalse(is_loopback_endpoint("https://s3.us-east-1.amazonaws.com"))


if __name__ == "__main__":
    unittest.main()
