import http.client
import io
import os
import tempfile
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import patch
from urllib.parse import urlsplit

import duckdb

import distduck.objects as objects_mod
from distduck.objects import (
    EMPTY_SHA256,
    ObjectError,
    ObjectStore,
    TransientObjectError,
    is_aws_s3_endpoint,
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
        self.assertTrue(is_aws_s3_endpoint("https://s3.us-east-1.amazonaws.com"))
        self.assertTrue(is_aws_s3_endpoint("https://s3.amazonaws.com"))
        self.assertFalse(is_aws_s3_endpoint("http://127.0.0.1:9000"))
        self.assertFalse(is_aws_s3_endpoint("https://storage.example.com"))

    def test_duckdb_url_and_secrets_for_aws_and_custom_s3(self):
        aws_store = ObjectStore(
            "https://s3.us-east-1.amazonaws.com",
            "bench-bucket",
            access_key="AKIA_TEST",
            secret_key="SECRET_TEST",
            session_token="TOK_TEST",
            region="us-east-1",
        )
        self.assertEqual(
            aws_store.duckdb_url("runs/abc/s=0/t=0/__dd_bucket=0/data_0.parquet"),
            "s3://bench-bucket/runs/abc/s=0/t=0/__dd_bucket=0/data_0.parquet",
        )
        self.assertEqual(aws_store.duckdb_url(), "s3://bench-bucket/")

        anon_store = ObjectStore("http://127.0.0.1:9000", "bench-bucket")
        self.assertEqual(
            anon_store.duckdb_url("runs/abc/s=0/f.parquet"),
            "http://127.0.0.1:9000/bench-bucket/runs/abc/s%3D0/f.parquet",
        )

        db = duckdb.connect()
        try:
            secrets = aws_store.configure_duckdb(db)
            self.assertEqual(secrets, ["dd_s3"])
            rows = db.execute(
                "SELECT name, type, scope FROM duckdb_secrets() WHERE name = 'dd_s3'"
            ).fetchall()
            self.assertEqual(rows, [("dd_s3", "s3", ["s3://bench-bucket/"])])
            aws_store.clear_duckdb(db, secrets)

            custom = ObjectStore(
                "http://127.0.0.1:9000",
                "minio-bucket",
                access_key="MINIO_AK",
                secret_key="MINIO_SK",
                region="us-east-1",
            )
            secrets2 = custom.configure_duckdb(db)
            self.assertEqual(secrets2, ["dd_s3"])
            rows2 = db.execute(
                "SELECT name, type, scope FROM duckdb_secrets() WHERE name = 'dd_s3'"
            ).fetchall()
            self.assertEqual(rows2, [("dd_s3", "s3", ["s3://minio-bucket/"])])
            custom.clear_duckdb(db, secrets2)
        finally:
            db.close()

    def test_imds_fallback_and_caching(self):
        old_cache = objects_mod._IMDS_CACHE
        old_unavail = objects_mod._IMDS_UNAVAILABLE
        try:
            objects_mod._IMDS_CACHE = None
            objects_mod._IMDS_UNAVAILABLE = False
            calls = []

            def fake_fetch():
                calls.append(1)
                return ("AK_IMDS", "SK_IMDS", "TOK_IMDS", 1e18)

            env = {
                k: v
                for k, v in os.environ.items()
                if not k.startswith("AWS_") and k != "DISTDUCK_AWS_IMDS"
            }
            with (
                patch.dict(os.environ, env, clear=True),
                patch.object(
                    objects_mod, "_fetch_imds_credentials", side_effect=fake_fetch
                ),
            ):
                s1 = ObjectStore.from_env("https://s3.us-east-1.amazonaws.com", "b")
                s2 = ObjectStore.from_env("https://s3.us-east-1.amazonaws.com", "b")
            self.assertTrue(s1.authenticated)
            self.assertEqual(
                (s1.access_key, s1.secret_key, s1.session_token),
                ("AK_IMDS", "SK_IMDS", "TOK_IMDS"),
            )
            self.assertEqual(
                (s2.access_key, s2.secret_key, s2.session_token),
                ("AK_IMDS", "SK_IMDS", "TOK_IMDS"),
            )
            self.assertEqual(len(calls), 1)
        finally:
            objects_mod._IMDS_CACHE = old_cache
            objects_mod._IMDS_UNAVAILABLE = old_unavail

    def test_snapshot_probes_only_first_parquet_file_per_table(self):
        with tempfile.TemporaryDirectory() as root:
            p0 = Path(root) / "part_000.parquet"
            db = duckdb.connect()
            try:
                db.execute(
                    f"COPY (SELECT 1::INT AS id, 'a'::VARCHAR AS name) TO '{p0}' (FORMAT parquet)"
                )
                store = ObjectStore("http://127.0.0.1:9000", "b")
                fake_objects = [
                    (f"tpch/nation/part_{i:03d}.parquet", 128) for i in range(10)
                ]
                seen_queries = []
                real_files_sql = objects_mod.files_sql

                def spy_files_sql(files, schema, *, source=False):
                    seen_queries.append(list(files))
                    return real_files_sql([str(p0)], schema, source=source)

                with (
                    patch.object(
                        ObjectStore, "objects", return_value=iter(fake_objects)
                    ),
                    patch.object(objects_mod, "files_sql", side_effect=spy_files_sql),
                ):
                    tables = store.snapshot(db, "tpch")
                self.assertEqual(len(tables["nation"]["files"]), 10)
                self.assertEqual(len(seen_queries), 1)
                self.assertEqual(len(seen_queries[0]), 1)
                self.assertEqual(
                    tables["nation"]["schema"], [("id", "INTEGER"), ("name", "VARCHAR")]
                )
            finally:
                db.close()

    def test_delete_prefix_parallel(self):
        store = ObjectStore("http://127.0.0.1:9000", "b")
        deleted = []
        lock = threading.Lock()

        def fake_delete(key):
            with lock:
                deleted.append(key)

        keys = [(f"runs/r1/s=0/t={i}.parquet", 10) for i in range(12)]
        with (
            patch.object(ObjectStore, "objects", return_value=iter(keys)),
            patch.object(ObjectStore, "delete", side_effect=fake_delete),
        ):
            removed = store.delete_prefix("runs/r1/")
        self.assertEqual(removed, 12)
        self.assertEqual(sorted(deleted), sorted(k for k, _ in keys))


if __name__ == "__main__":
    unittest.main()
