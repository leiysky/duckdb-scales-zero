"""Authenticated worker leases over HTTP(S). All query data travels through object storage."""

import argparse
import hmac
import http.client
import ipaddress
import json
import math
import multiprocessing
import os
import queue
import socket
import ssl
import sys
import threading
import time
import uuid
from collections import deque
from functools import partial
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.parse import urlsplit

from .runtime import Workers, engine, mark_work, run_attempt
from .storage import apply_settings

VERSION = 1
MAX_MESSAGE = 32 * 1024 * 1024


def secret(path):
    value = Path(path).read_text().strip()
    if len(value) < 32 or not value.isascii() or not value.isalnum():
        raise ValueError(
            "use a secret file containing at least 32 ASCII letters or digits"
        )
    return value


def encode(value):
    data = json.dumps(value, separators=(",", ":"), allow_nan=False).encode()
    if len(data) > MAX_MESSAGE:
        raise ValueError("control message exceeds 32 MiB")
    return data


class Lease:
    def __init__(self, pool, hello):
        self.pool = pool
        self.instance = hello["instance"]
        self.name = hello["name"]
        self.pid = hello["pid"]
        self.last_seen = time.monotonic()
        self.messages = deque()
        self.job = None
        self.lease = None
        self.lost = False
        self.working = False

    def recv(self):
        return self.messages.popleft()

    def send(self, job):
        with self.pool.condition:
            if self.lost:
                raise BrokenPipeError("worker disconnected")
            lease = uuid.uuid4().hex
            payload = {k: v for k, v in job.items() if k not in ("root", "race_clock")}
            self.wire = encode(
                dict(
                    self.pool.envelope,
                    action="run",
                    lease=lease,
                    job=payload,
                    threads=self.pool.threads,
                    memory=self.pool.memory,
                )
            )
            self.job, self.lease = job, lease
            self.working = False
            self.pool.condition.notify_all()

    def terminate(self):
        with self.pool.condition:
            if not self.lost:
                self.lost = True
                self.pool.incoming.put((self, ("lost",)))
                self.pool.condition.notify_all()


class ControlHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *_):
        pass

    def do_POST(self):
        pool = self.server.pool
        if self.path != "/v1/poll":
            self.send_error(404)
            return
        value = self.headers.get("Authorization", "")
        if not hmac.compare_digest(value.encode(), pool.authorization):
            self.send_error(403)
            return
        try:
            length = int(self.headers.get("Content-Length", "0"))
            if not 0 < length <= MAX_MESSAGE:
                self.send_error(413)
                return
            request = json.loads(self.rfile.read(length))
            reply = pool.poll(request)
            if not isinstance(reply, bytes):
                reply = encode(reply)
        except (KeyError, IndexError, ValueError, TypeError):
            self.send_error(400, "invalid control message")
            return
        try:
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(reply)))
            if pool.closing:
                self.send_header("Connection", "close")
                self.close_connection = True
            self.end_headers()
            self.wfile.write(reply)
        except ConnectionError:
            # A lost reply is safe: the worker reports its existing lease on reconnect.
            pass


class ControlServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True

    def handle_error(self, request, client_address):
        _, exc, _ = sys.exc_info()
        if isinstance(exc, (ConnectionResetError, BrokenPipeError, TimeoutError)):
            return
        super().handle_error(request, client_address)

    def get_request(self):
        conn, peer = super().get_request()
        conn.settimeout(10)
        conn.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        if self.tls:
            conn = self.tls.wrap_socket(
                conn, server_side=True, do_handshake_on_connect=False
            )
        return conn, peer


class NetworkWorkers:
    """The scheduler owns slots. HTTP handlers enqueue events under the registry lock."""

    network = True

    def __init__(
        self,
        n,
        threads,
        memory_mb,
        scratch=None,
        *,
        listen,
        token_file,
        cert=None,
        key=None,
        heartbeat_timeout=10,
        connect_timeout=30,
    ):
        if n < 1 or threads < n or memory_mb < n:
            raise ValueError("insufficient budget for network workers")
        if not all(
            math.isfinite(t) and t > 0 for t in (heartbeat_timeout, connect_timeout)
        ):
            raise ValueError("worker timeouts must be positive and finite")
        host, port = listen.rsplit(":", 1)
        ip = ipaddress.IPv4Address(host)
        if ip.is_unspecified or not ip.is_private:
            raise ValueError("bind the coordinator to a specific private IPv4 address")
        if bool(cert) != bool(key) or (not ip.is_loopback and not cert):
            raise ValueError(
                "a private-network listener requires a TLS certificate and key"
            )
        self.authorization = ("Bearer " + secret(token_file)).encode()
        self.n, self.threads, self.memory = n, threads // n, memory_mb // n
        self.heartbeat_timeout, self.connect_timeout = (
            heartbeat_timeout,
            connect_timeout,
        )
        self.interval = min(0.25, heartbeat_timeout / 5)
        self.condition = threading.Condition()
        self.incoming = queue.Queue()
        self.nodes = {}
        self.slots = {}
        self.idle = set()
        self.usage, self.pids = [], []
        self.unconfirmed = set()
        self.closing = False
        self.retired_at = None
        self.empty_since = None
        self.epoch = uuid.uuid4().hex
        self.envelope = dict(
            epoch=self.epoch, interval=self.interval, timeout=self.heartbeat_timeout
        )
        self.server = ControlServer(
            (str(ip), int(port)), ControlHandler, bind_and_activate=False
        )
        self.server.tls = None
        try:
            if cert:
                context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
                context.load_cert_chain(cert, key)
                self.server.tls = context
            self.server.server_bind()
            self.server.server_activate()
        except BaseException:
            self.server.server_close()
            raise
        self.server.pool = self
        self.thread = threading.Thread(
            target=self.server.serve_forever, args=(0.05,), daemon=True
        )
        self.thread.start()

    def poll(self, m):
        if m["version"] != VERSION or not all(
            isinstance(m[k], str) and 0 < len(m[k]) <= 128 for k in ("name", "instance")
        ):
            raise ValueError("incompatible worker registration")
        if not all(
            isinstance(m[k], int) and m[k] > 0 for k in ("threads", "memory", "pid")
        ):
            raise ValueError("invalid worker budget")
        with self.condition:
            if not m.get("lease") or m.get("state") == "done":
                self.unconfirmed.discard(m["instance"])
                self.condition.notify_all()
            reply = self.envelope
            slot = self.nodes.get(m["instance"])
            lease = m.get("lease")
            if lease and (m.get("epoch") != self.epoch or slot is None):
                return dict(reply, action="cancel")
            if self.closing or (slot and slot.lost):
                if lease and m.get("state") != "done":
                    return dict(reply, action="cancel")
                self.unconfirmed.discard(m["instance"])
                self.condition.notify_all()
                if slot and slot.lost and slot not in self.slots:
                    self.nodes.pop(slot.instance, None)
                return dict(reply, action="idle")
            if slot is None:
                if m["threads"] < self.threads or m["memory"] < self.memory:
                    return dict(reply, action="capacity")
                if len(self.nodes) >= self.n or any(
                    s.name == m["name"] for s in self.nodes.values()
                ):
                    return dict(reply, action="standby")
                slot = Lease(self, m)
                self.nodes[slot.instance] = slot
                self.incoming.put((slot, ("ready", slot.pid)))
            slot.last_seen = time.monotonic()
            if lease and lease == slot.lease:
                if m.get("started") and not slot.working:
                    slot.working = True
                    if slot.job.get("race_clock"):
                        mark_work(slot.job["race_clock"], time.monotonic())
                if m.get("state") == "done":
                    outcome = m["outcome"]
                    if outcome[0] == "committed":
                        self.incoming.put((slot, ("committed", outcome[1], outcome[2])))
                    elif outcome[0] == "error":
                        self.incoming.put(
                            (slot, ("error", str(outcome[1]), str(outcome[2])))
                        )
                    else:
                        raise ValueError("unexpected worker result")
                    slot.job = slot.lease = slot.wire = None
                else:
                    return dict(reply, action="continue")
            elif lease and m.get("state") != "done":
                return dict(reply, action="cancel")
            if not slot.job and not self.closing:
                self.condition.wait_for(
                    lambda: slot.job or slot.lost or self.closing, self.interval
                )
            if slot.job and not slot.lost and not self.closing:
                return slot.wire
            return dict(reply, action="idle")

    def events(self, timeout):
        now = time.monotonic()
        with self.condition:
            for slot in list(self.nodes.values()):
                if now - slot.last_seen > self.heartbeat_timeout:
                    slot.terminate()
                    # A silent node cannot reserve a slot indefinitely.
                    if slot not in self.slots:
                        self.nodes.pop(slot.instance, None)
        try:
            slot, msg = self.incoming.get(timeout=timeout)
        except queue.Empty:
            if not self.slots:
                if self.empty_since is None:
                    self.empty_since = now
                elif now - self.empty_since > self.connect_timeout:
                    raise TimeoutError("no eligible network worker connected")
            return []
        if msg[0] == "ready":
            self.slots[slot] = slot
            self.pids.append(slot.pid)
            self.empty_since = None
        if slot not in self.slots:
            return []
        slot.messages.append(msg)
        return [slot]

    def start_all(self, stop=None):
        end = time.monotonic() + self.connect_timeout
        while len(self.idle) < self.n:
            if stop and stop.is_set():
                raise InterruptedError("query cancelled")
            if time.monotonic() >= end:
                raise TimeoutError(
                    f"registered {len(self.idle)}/{self.n} eligible network workers"
                )
            for slot in self.events(0.05):
                if slot.recv()[0] == "ready":
                    self.idle.add(slot)
                else:
                    self.drop(slot)

    def drop(self, slot):
        with self.condition:
            self.idle.discard(slot)
            self.slots.pop(slot, None)
            if slot.lease:
                self.unconfirmed.add(slot.instance)
            if time.monotonic() - slot.last_seen >= self.heartbeat_timeout:
                self.nodes.pop(slot.instance, None)
            self.condition.notify_all()

    def spawn(self):
        # Daemons reconnect themselves; surviving workers can take any pending task.
        pass

    def retire(self):
        with self.condition:
            if self.closing:
                return
            self.closing = True
            self.unconfirmed.update(s.instance for s in self.nodes.values() if s.lease)
            self.condition.notify_all()

    def close(self):
        self.retire()
        with self.condition:
            if self.condition.wait_for(
                lambda: not self.unconfirmed, self.heartbeat_timeout + 1
            ):
                self.retired_at = time.monotonic()
        self.server.shutdown()
        self.server.server_close()
        self.thread.join()


def task_child(pipe, job, scratch, threads, memory):
    parent = multiprocessing.parent_process()

    def monitor_parent():
        parent.join()
        os._exit(76)

    threading.Thread(target=monitor_parent, daemon=True).start()
    try:
        db = engine(threads, memory, Path(scratch) / "spill")
        try:
            apply_settings(db, job.get("settings", {}))
            winner, created = run_attempt(
                db, dict(job, root=scratch, race_clock=str(Path(scratch) / "started"))
            )
        finally:
            db.close()
        pipe.send(
            [
                "committed",
                winner["attempt"],
                winner["manifest_request_seconds"] if created else None,
            ]
        )
    except Exception as error:
        pipe.send(["error", type(error).__name__, str(error)])
    finally:
        pipe.close()


class Attempt:
    def __init__(self, reply, scratch):
        self.lease = reply["lease"]
        self.folder = TemporaryDirectory(dir=scratch)
        ctx = multiprocessing.get_context("spawn")
        self.reader, writer = ctx.Pipe(duplex=False)
        self.proc = ctx.Process(
            target=task_child,
            args=(
                writer,
                reply["job"],
                self.folder.name,
                reply["threads"],
                reply["memory"],
            ),
        )
        self.proc.start()
        writer.close()
        self.outcome = None

    def status(self):
        if self.outcome is None and self.reader.poll():
            try:
                self.outcome = self.reader.recv()
            except EOFError:
                self.outcome = [
                    "error",
                    "TransientObjectError",
                    "task process exited before acknowledgement",
                ]
        return dict(
            lease=self.lease,
            state="done" if self.outcome and not self.proc.is_alive() else "running",
            outcome=self.outcome,
            started=(Path(self.folder.name) / "started").exists(),
        )

    def close(self):
        if self.proc.is_alive():
            self.proc.kill()
        self.proc.join()
        self.proc.close()
        self.reader.close()
        self.folder.cleanup()


def serve_worker(a):
    url = urlsplit(a.coordinator)
    if (
        url.path not in ("", "/")
        or not url.hostname
        or url.query
        or url.fragment
        or url.username
    ):
        raise ValueError("expected the coordinator origin")
    context = None
    if url.scheme == "https":
        context = ssl.create_default_context(cafile=a.ca)
    elif url.scheme != "http" or url.hostname not in ("127.0.0.1", "::1", "localhost"):
        raise ValueError("use HTTPS for cross-host coordination")
    auth = "Bearer " + secret(a.token_file)
    if a.scratch:
        a.scratch.mkdir(parents=True, exist_ok=True)
    if a.threads <= 0 or a.memory_mb <= 0 or not 0 < len(a.name) <= 128:
        raise ValueError("invalid node name or budget")
    hello = dict(
        version=VERSION,
        instance=uuid.uuid4().hex,
        name=a.name,
        pid=os.getpid(),
        threads=a.threads,
        memory=a.memory_mb,
    )
    epoch, attempt = None, None
    timeout, interval = 3, 0.1
    seen = time.monotonic()
    if context:
        conn = http.client.HTTPSConnection(url.hostname, url.port, context=context)
    else:
        conn = http.client.HTTPConnection(url.hostname, url.port)
    try:
        while True:
            status = attempt.status() if attempt else {"state": "idle"}
            body = encode(dict(hello, epoch=epoch, **status))
            conn.timeout = timeout
            if conn.sock:
                conn.sock.settimeout(timeout)
            try:
                conn.request(
                    "POST",
                    "/v1/poll",
                    body,
                    {"Authorization": auth, "Content-Type": "application/json"},
                )
                response = conn.getresponse()
                if response.status in (400, 403):
                    raise ValueError(
                        f"coordinator rejected registration (HTTP {response.status})"
                    )
                if response.status != 200:
                    raise ConnectionError(
                        f"control endpoint returned {response.status}"
                    )
                size = int(response.getheader("Content-Length", "-1"))
                if not 0 < size <= MAX_MESSAGE:
                    raise ValueError("invalid control response length")
                payload = response.read(size)
                if len(payload) != size:
                    raise ConnectionError("incomplete control response")
                reply = json.loads(payload)
            except ssl.SSLCertVerificationError:
                raise
            except (OSError, http.client.HTTPException):
                conn.close()
                if attempt and time.monotonic() - seen >= timeout:
                    attempt.close()
                    attempt = None
                time.sleep(interval)
                continue
            seen = time.monotonic()
            epoch, interval, timeout = (
                reply["epoch"],
                reply["interval"],
                reply["timeout"],
            )
            action = reply["action"]
            if action == "continue":
                if attempt:
                    # Finish promptly even when the heartbeat interval is long.
                    attempt.reader.poll(interval)
                continue
            if action == "run" and attempt and reply["lease"] == attempt.lease:
                continue
            if attempt:
                attempt.close()
                attempt = None
            if action == "run":
                if (
                    not reply["job"].get("remote")
                    or not 0 < reply["threads"] <= a.threads
                    or not 0 < reply["memory"] <= a.memory_mb
                ):
                    raise ValueError("invalid network task or resource reservation")
                reply["job"]["node"] = a.name
                reply["job"]["lease"] = reply["lease"]
                attempt = Attempt(reply, a.scratch)
            elif action in ("standby", "capacity", "idle"):
                time.sleep(interval if action != "idle" else min(interval, 0.01))
    finally:
        conn.close()
        if attempt:
            attempt.close()


def worker_main():
    p = argparse.ArgumentParser(
        description="Run one DuckDB worker slot for a trusted coordinator."
    )
    p.add_argument("coordinator", help="HTTPS origin, or HTTP on loopback")
    p.add_argument("--name", default=socket.gethostname(), help="unique daemon name")
    p.add_argument("--threads", type=int, required=True)
    p.add_argument("--memory-mb", type=int, required=True)
    p.add_argument("--scratch", type=Path)
    p.add_argument("--token-file", type=Path, required=True)
    p.add_argument("--ca", type=Path, help="CA certificate for the coordinator")
    serve_worker(p.parse_args())


def network_options(p):
    p.add_argument(
        "--listen",
        metavar="IP:PORT",
        help="accept external worker daemons on this private address",
    )
    p.add_argument("--token-file", type=Path, help="shared control-plane secret file")
    p.add_argument("--tls-cert", type=Path)
    p.add_argument("--tls-key", type=Path)
    p.add_argument("--heartbeat-timeout", type=float, default=10)
    p.add_argument("--connect-timeout", type=float, default=30)


def worker_factory(args):
    if not getattr(args, "listen", None):
        if any(getattr(args, k, None) for k in ("token_file", "tls_cert", "tls_key")):
            raise ValueError("network worker options require --listen")
        return Workers
    if not args.token_file:
        raise ValueError("--listen requires --token-file")
    return partial(
        NetworkWorkers,
        listen=args.listen,
        token_file=args.token_file,
        cert=args.tls_cert,
        key=args.tls_key,
        heartbeat_timeout=args.heartbeat_timeout,
        connect_timeout=args.connect_timeout,
    )
