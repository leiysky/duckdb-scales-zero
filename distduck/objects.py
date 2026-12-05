"""Path-style anonymous S3 operations for the benchmark service, including conditional commit."""

import http.client
import json
import time
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import quote, urlencode, urlsplit
from xml.etree import ElementTree

from .storage import files_sql


class ObjectError(OSError):
    def __init__(self, status, key):
        super().__init__(f"object request failed ({status}) for {key}")
        self.status = status


class TransientObjectError(ObjectError):
    pass


@dataclass(frozen=True)
class ObjectStore:
    endpoint: str
    bucket: str
    attempt_tag: str | None = None

    def url(self, key=""):
        return (
            self.endpoint.rstrip("/")
            + "/"
            + quote(self.bucket, safe="")
            + "/"
            + quote(key, safe="/")
        )

    def request(self, method, key, body=None, headers=None, params=None):
        url = urlsplit(self.url(key))
        if url.scheme not in ("http", "https"):
            raise ValueError("expected an HTTP(S) object-store endpoint")
        cls = (
            http.client.HTTPSConnection
            if url.scheme == "https"
            else http.client.HTTPConnection
        )
        conn = cls(url.hostname, url.port, timeout=60)
        try:
            path = url.path + ("?" + urlencode(params) if params else "")
            headers = dict(headers or {})
            if self.attempt_tag:
                headers["x-goose-attempt"] = self.attempt_tag
            conn.request(method, path, body=body, headers=headers)
            response = conn.getresponse()
            data = response.read()
            if not 200 <= response.status < 300:
                raise (TransientObjectError if response.status >= 500 else ObjectError)(
                    response.status, key
                )
            return data
        finally:
            conn.close()

    def upload(self, key, path):
        size = path.stat().st_size
        if size > 5 * 1024**3:
            raise ValueError("object exceeds the 5 GiB single-PUT contract")
        with path.open("rb") as stream:
            self.request("PUT", key, stream, {"Content-Length": str(size)})
        return self.url(key)

    def read_commit(self, key):
        for attempt in range(3):
            try:
                return json.loads(self.request("GET", key))
            except (OSError, http.client.HTTPException) as error:
                if isinstance(error, ObjectError):
                    if error.status == 404:
                        return None
                    if error.status < 500:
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
                    and error.status < 500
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
        tables = {}
        prefix = prefix.strip("/")
        for key, size in self.objects(prefix + "/" if prefix else ""):
            if not prefix and key.startswith("runs/"):
                continue
            if key.endswith(".parquet"):
                relative = Path(key).relative_to(prefix)
                table = relative.stem if len(relative.parts) == 1 else relative.parts[0]
                target = tables.setdefault(table, {"files": [], "sizes": {}})
                url = self.url(key)
                target["files"].append(url)
                target["sizes"][url] = size
        if not tables:
            raise ValueError("empty remote snapshot")
        for table in tables.values():
            table["files"].sort()
            table["schema"] = [
                r[:2]
                for r in db.execute(
                    "DESCRIBE FROM " + files_sql(table["files"], [], source=True)
                ).fetchall()
            ]
            if len(table["files"]) == 1:
                table["row_groups"] = db.execute(
                    "SELECT num_row_groups FROM parquet_file_metadata(?)",
                    [table["files"][0]],
                ).fetchone()[0]
        return tables
