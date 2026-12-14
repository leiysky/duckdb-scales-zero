"""Path-style S3-compatible object operations with optional AWS SigV4 signing and conditional commit."""

import hashlib
import hmac
import http.client
import json
import os
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from urllib.parse import quote, urlsplit
from xml.etree import ElementTree

from .storage import files_sql

EMPTY_SHA256 = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
LOOPBACK_HOSTS = {"127.0.0.1", "localhost", "::1"}
_IMDS_HOST = "169.254.169.254"
_IMDS_LOCK = threading.Lock()
_IMDS_CACHE: tuple[str, str, str, float] | None = None
_IMDS_UNAVAILABLE = False


def _hmac_sha256(key: bytes, msg: str) -> bytes:
    return hmac.new(key, msg.encode("utf-8"), hashlib.sha256).digest()


def _encode_query(params: dict[str, str] | None) -> str:
    if not params:
        return ""
    pairs = sorted(
        (quote(str(k), safe="~"), quote(str(v), safe="~")) for k, v in params.items()
    )
    return "&".join(f"{k}={v}" for k, v in pairs)


def is_loopback_endpoint(endpoint: str) -> bool:
    return (urlsplit(endpoint).hostname or "").lower() in LOOPBACK_HOSTS


def is_aws_s3_endpoint(endpoint: str) -> bool:
    host = (urlsplit(endpoint).hostname or "").lower()
    return host == "s3.amazonaws.com" or (
        (host.startswith("s3.") or host.startswith("s3-"))
        and host.endswith(".amazonaws.com")
    )


def _fetch_imds_credentials() -> tuple[str, str, str, float]:
    conn = http.client.HTTPConnection(_IMDS_HOST, 80, timeout=0.5)
    try:
        conn.request(
            "PUT",
            "/latest/api/token",
            headers={"X-aws-ec2-metadata-token-ttl-seconds": "21600"},
        )
        token_resp = conn.getresponse()
        token = token_resp.read().decode("utf-8").strip()
        if token_resp.status != 200 or not token:
            raise OSError(f"IMDSv2 token request failed ({token_resp.status})")
        hdrs = {"X-aws-ec2-metadata-token": token}
        conn.request("GET", "/latest/meta-data/iam/security-credentials/", headers=hdrs)
        role_resp = conn.getresponse()
        roles = [
            line.strip()
            for line in role_resp.read().decode("utf-8").splitlines()
            if line.strip()
        ]
        if role_resp.status != 200 or not roles:
            raise OSError(f"IMDSv2 role lookup failed ({role_resp.status})")
        conn.request(
            "GET",
            "/latest/meta-data/iam/security-credentials/" + quote(roles[0], safe=""),
            headers=hdrs,
        )
        cred_resp = conn.getresponse()
        payload = json.loads(cred_resp.read().decode("utf-8"))
        if cred_resp.status != 200:
            raise OSError(f"IMDSv2 credentials failed ({cred_resp.status})")
        ak = payload["AccessKeyId"]
        sk = payload["SecretAccessKey"]
        st = payload["Token"]
        exp_str = payload.get("Expiration")
        if exp_str:
            exp_dt = datetime.fromisoformat(exp_str.replace("Z", "+00:00"))
            ttl = max(60.0, (exp_dt - datetime.now(UTC)).total_seconds())
        else:
            ttl = 900.0
        return ak, sk, st, time.monotonic() + ttl
    finally:
        conn.close()


def _load_imds_credentials() -> tuple[str, str, str] | None:
    global _IMDS_CACHE, _IMDS_UNAVAILABLE
    mode = os.environ.get("DISTDUCK_AWS_IMDS", "auto").lower()
    if mode in ("0", "false", "off", "no"):
        return None
    now = time.monotonic()
    with _IMDS_LOCK:
        if _IMDS_CACHE is not None and now < _IMDS_CACHE[3] - 300.0:
            return _IMDS_CACHE[:3]
        if _IMDS_UNAVAILABLE and mode not in ("1", "true", "on", "yes"):
            return None
        try:
            _IMDS_CACHE = _fetch_imds_credentials()
            _IMDS_UNAVAILABLE = False
            return _IMDS_CACHE[:3]
        except (OSError, http.client.HTTPException, ValueError, KeyError):
            _IMDS_UNAVAILABLE = True
            return None


class ObjectError(OSError):
    def __init__(self, status, key):
        super().__init__(f"object request failed ({status}) for {key}")
        self.status = status


class TransientObjectError(ObjectError):
    pass


def is_transient_error(error: Exception) -> bool:
    if isinstance(error, TransientObjectError):
        return True
    if isinstance(error, ObjectError):
        return error.status >= 500 or error.status == 429
    return False


@dataclass(frozen=True)
class ObjectStore:
    endpoint: str
    bucket: str
    attempt_tag: str | None = None
    access_key: str | None = None
    secret_key: str | None = None
    session_token: str | None = None
    region: str = "us-east-1"

    @classmethod
    def from_env(
        cls,
        endpoint: str,
        bucket: str,
        *,
        attempt_tag: str | None = None,
        region: str | None = None,
    ) -> "ObjectStore":
        access_key = os.environ.get("AWS_ACCESS_KEY_ID") or None
        secret_key = os.environ.get("AWS_SECRET_ACCESS_KEY") or None
        session_token = os.environ.get("AWS_SESSION_TOKEN") or None
        resolved_region = (
            region
            or os.environ.get("AWS_REGION")
            or os.environ.get("AWS_DEFAULT_REGION")
            or "us-east-1"
        )
        if not (access_key and secret_key):
            access_key = secret_key = session_token = None
            if is_aws_s3_endpoint(endpoint):
                imds = _load_imds_credentials()
                if imds is not None:
                    access_key, secret_key, session_token = imds
        return cls(
            endpoint=endpoint,
            bucket=bucket,
            attempt_tag=attempt_tag,
            access_key=access_key,
            secret_key=secret_key,
            session_token=session_token,
            region=resolved_region,
        )

    @classmethod
    def from_remote(cls, remote: dict, attempt_tag: str | None = None) -> "ObjectStore":
        access_key = remote.get("access_key")
        secret_key = remote.get("secret_key")
        session_token = remote.get("session_token")
        region = remote.get("region")
        if access_key and secret_key:
            return cls(
                endpoint=remote["endpoint"],
                bucket=remote["bucket"],
                attempt_tag=attempt_tag,
                access_key=access_key,
                secret_key=secret_key,
                session_token=session_token,
                region=region or "us-east-1",
            )
        return cls.from_env(
            remote["endpoint"],
            remote["bucket"],
            attempt_tag=attempt_tag,
            region=region,
        )

    @property
    def authenticated(self) -> bool:
        return bool(self.access_key and self.secret_key)

    def url(self, key=""):
        return (
            self.endpoint.rstrip("/")
            + "/"
            + quote(self.bucket, safe="")
            + "/"
            + quote(key, safe="/")
        )

    def duckdb_url(self, key=""):
        """URL passed to DuckDB's reader: s3:// when authenticated, HTTP(S) when anonymous."""
        if self.authenticated:
            return f"s3://{self.bucket}/{key.lstrip('/')}"
        return self.url(key)

    def sign_headers(
        self,
        method: str,
        url,
        headers: dict[str, str],
        params: dict[str, str] | None,
        body,
        *,
        now: datetime | None = None,
    ) -> dict[str, str]:
        """Compute AWS Signature Version 4 headers using Python stdlib only."""
        if not self.authenticated:
            return headers
        dt = now or datetime.now(UTC)
        amz_date = dt.strftime("%Y%m%dT%H%M%SZ")
        date_stamp = dt.strftime("%Y%m%d")

        if body is None or body == b"":
            payload_hash = EMPTY_SHA256
        elif isinstance(body, (bytes, bytearray)):
            payload_hash = hashlib.sha256(body).hexdigest()
        else:
            payload_hash = "UNSIGNED-PAYLOAD"

        signed = dict(headers)
        signed["x-amz-date"] = amz_date
        signed["x-amz-content-sha256"] = payload_hash
        if self.session_token:
            signed["x-amz-security-token"] = self.session_token

        canonical_map = {"host": url.netloc}
        for k, v in signed.items():
            lk = k.lower()
            if lk == "content-length":
                continue
            canonical_map[lk] = " ".join(str(v).strip().split())
        sorted_headers = sorted(canonical_map.items())
        canonical_headers = "".join(f"{k}:{v}\n" for k, v in sorted_headers)
        signed_headers = ";".join(k for k, _ in sorted_headers)

        canonical_query = _encode_query(params)

        canonical_uri = url.path or "/"
        canonical_request = "\n".join(
            [
                method.upper(),
                canonical_uri,
                canonical_query,
                canonical_headers,
                signed_headers,
                payload_hash,
            ]
        )
        scope = f"{date_stamp}/{self.region}/s3/aws4_request"
        string_to_sign = "\n".join(
            [
                "AWS4-HMAC-SHA256",
                amz_date,
                scope,
                hashlib.sha256(canonical_request.encode("utf-8")).hexdigest(),
            ]
        )
        k_date = _hmac_sha256(("AWS4" + self.secret_key).encode("utf-8"), date_stamp)
        k_region = _hmac_sha256(k_date, self.region)
        k_service = _hmac_sha256(k_region, "s3")
        k_signing = _hmac_sha256(k_service, "aws4_request")
        signature = hmac.new(
            k_signing, string_to_sign.encode("utf-8"), hashlib.sha256
        ).hexdigest()
        signed["Authorization"] = (
            f"AWS4-HMAC-SHA256 Credential={self.access_key}/{scope}, "
            f"SignedHeaders={signed_headers}, Signature={signature}"
        )
        return signed

    def configure_duckdb(self, db) -> list[str]:
        """Configure DuckDB HTTP/S3 access for this store and return created secret names."""
        created = []
        if is_loopback_endpoint(self.endpoint):
            # Prevent host http_proxy env vars (e.g. with trailing slash) from breaking loopback reads.
            db.execute("SET http_proxy = ''")
        if self.authenticated:
            token_clause = ", SESSION_TOKEN ?" if self.session_token else ""
            if is_aws_s3_endpoint(self.endpoint):
                params = [self.access_key, self.secret_key, self.region]
                if self.session_token:
                    params.append(self.session_token)
                params.append(self.duckdb_url())
                db.execute(
                    f"CREATE OR REPLACE TEMPORARY SECRET dd_s3 (TYPE S3, KEY_ID ?, SECRET ?, "
                    f"REGION ?{token_clause}, SCOPE ?)",
                    params,
                )
            else:
                parsed = urlsplit(self.endpoint)
                use_ssl = "true" if parsed.scheme == "https" else "false"
                params = [self.access_key, self.secret_key, self.region, parsed.netloc]
                if self.session_token:
                    params.append(self.session_token)
                params.append(self.duckdb_url())
                db.execute(
                    f"CREATE OR REPLACE TEMPORARY SECRET dd_s3 (TYPE S3, KEY_ID ?, SECRET ?, "
                    f"REGION ?, ENDPOINT ?, URL_STYLE 'path', USE_SSL {use_ssl}"
                    f"{token_clause}, SCOPE ?)",
                    params,
                )
            created.append("dd_s3")
        if self.attempt_tag:
            db.execute(
                "CREATE OR REPLACE TEMPORARY SECRET dd_attempt (TYPE HTTP, SCOPE ?, "
                "EXTRA_HTTP_HEADERS map(['x-goose-attempt'], [?]))",
                [self.duckdb_url(), self.attempt_tag],
            )
            created.append("dd_attempt")
        return created

    def clear_duckdb(self, db, secrets: list[str]):
        for name in reversed(secrets):
            db.execute(f"DROP TEMPORARY SECRET IF EXISTS {name}")

    def request(self, method, key, body=None, headers=None, params=None):
        url = urlsplit(self.url(key))
        if url.scheme not in ("http", "https"):
            raise ValueError("expected an HTTP(S) object-store endpoint")
        cls = (
            http.client.HTTPSConnection
            if url.scheme == "https"
            else http.client.HTTPConnection
        )
        conn = cls(url.hostname, url.port, timeout=120)
        try:
            query = _encode_query(params)
            path = url.path + ("?" + query if query else "")
            req_headers = dict(headers or {})
            if self.attempt_tag:
                req_headers["x-goose-attempt"] = self.attempt_tag
            req_headers = self.sign_headers(method, url, req_headers, params, body)
            conn.request(method, path, body=body, headers=req_headers)
            response = conn.getresponse()
            data = response.read()
            if not 200 <= response.status < 300:
                transient = response.status >= 500 or response.status == 429
                raise (TransientObjectError if transient else ObjectError)(
                    response.status, key
                )
            return data
        finally:
            conn.close()

    def upload(self, key, path):
        path = Path(path)
        size = path.stat().st_size
        if size > 5 * 1024**3:
            raise ValueError("object exceeds the 5 GiB single-PUT contract")
        for attempt in range(3):
            try:
                with path.open("rb") as stream:
                    self.request("PUT", key, stream, {"Content-Length": str(size)})
                return self.duckdb_url(key)
            except (OSError, http.client.HTTPException) as error:
                if isinstance(error, ObjectError) and not is_transient_error(error):
                    raise
                if attempt == 2:
                    raise
                time.sleep(0.05 * (2**attempt))
        return self.duckdb_url(key)

    def delete(self, key):
        try:
            self.request("DELETE", key)
        except ObjectError as error:
            if error.status != 404:
                raise

    def delete_prefix(self, prefix):
        keys = [key for key, _ in self.objects(prefix)]
        if len(keys) > 1:
            with ThreadPoolExecutor(max_workers=min(16, len(keys))) as pool:
                list(pool.map(self.delete, keys))
        elif keys:
            self.delete(keys[0])
        return len(keys)

    def read_commit(self, key):
        for attempt in range(3):
            try:
                return json.loads(self.request("GET", key))
            except (OSError, http.client.HTTPException) as error:
                if isinstance(error, ObjectError):
                    if error.status == 404:
                        return None
                    if not is_transient_error(error):
                        raise
                if attempt == 2:
                    raise
                time.sleep(0.05 * (2**attempt))

    def commit(self, key, record):
        body = json.dumps(record).encode()
        for attempt in range(3):
            try:
                self.request(
                    "PUT",
                    key,
                    body,
                    {"If-None-Match": "*", "Content-Length": str(len(body))},
                )
                return record, True
            except (OSError, http.client.HTTPException) as error:
                if (
                    isinstance(error, ObjectError)
                    and error.status not in (409, 412)
                    and not is_transient_error(error)
                ):
                    raise
                # A dropped response may follow a successful create. The stored manifest decides.
                existing = self.read_commit(key)
                if existing is not None:
                    return existing, False
                if attempt == 2:
                    raise
                time.sleep(0.05 * (2**attempt))

    def objects(self, prefix):
        params = {"list-type": "2", "prefix": prefix}
        while True:
            tree = ElementTree.fromstring(self.request("GET", "", params=params))
            for obj in tree.findall("{*}Contents"):
                yield obj.findtext("{*}Key"), int(obj.findtext("{*}Size"))
            if tree.findtext("{*}IsTruncated", "false").lower() != "true":
                break
            token = tree.findtext("{*}NextContinuationToken")
            if not token or token == params.get("continuation-token"):
                raise ValueError("invalid continuation token in object listing")
            params["continuation-token"] = token

    def snapshot(self, db, prefix):
        secrets = self.configure_duckdb(db)
        try:
            tables = {}
            prefix = prefix.strip("/")
            for key, size in self.objects(prefix + "/" if prefix else ""):
                if not prefix and key.startswith("runs/"):
                    continue
                if key.endswith(".parquet"):
                    relative = Path(key).relative_to(prefix)
                    table = (
                        relative.stem if len(relative.parts) == 1 else relative.parts[0]
                    )
                    target = tables.setdefault(table, {"files": [], "sizes": {}})
                    url = self.duckdb_url(key)
                    target["files"].append(url)
                    target["sizes"][url] = size
            if not tables:
                raise ValueError("empty remote snapshot")
            for table in tables.values():
                table["files"].sort()
                # Probe a single Parquet footer for schema to avoid reading hundreds of footers at scale.
                table["schema"] = [
                    r[:2]
                    for r in db.execute(
                        "DESCRIBE FROM "
                        + files_sql([table["files"][0]], [], source=True)
                    ).fetchall()
                ]
                if len(table["files"]) == 1:
                    table["row_groups"] = db.execute(
                        "SELECT num_row_groups FROM parquet_file_metadata(?)",
                        [table["files"][0]],
                    ).fetchone()[0]
            return tables
        finally:
            self.clear_duckdb(db, secrets)
