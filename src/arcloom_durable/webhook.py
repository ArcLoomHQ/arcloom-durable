"""Loopback HTTP ingress bound to one explicitly configured source and tenant."""

import hashlib
import hmac
import json
import sqlite3
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from .storage import Store
from .types import Event, VersionMismatch


def signature(key: bytes, body: bytes) -> str:
    return "sha256=" + hmac.new(key, body, hashlib.sha256).hexdigest()


def webhook(store: Store, key: bytes, port: int = 0) -> ThreadingHTTPServer:
    """Return a bound server. The caller owns serve_forever, shutdown and server_close."""
    if not isinstance(key, bytes) or not key:
        raise ValueError("A webhook signing key is required")

    class Handler(BaseHTTPRequestHandler):
        def setup(self):
            super().setup()
            self.connection.settimeout(10)

        def do_POST(self):
            if self.path != "/events":
                return self.send_error(404)
            try:
                size = int(self.headers.get("Content-Length", ""))
            except ValueError:
                return self.send_error(411)
            if not 0 < size <= 65536 or "Transfer-Encoding" in self.headers:
                return self.send_error(413)
            body = self.rfile.read(size)
            supplied = self.headers.get("X-ArcLoom-Signature", "")
            if len(body) != size or not supplied.isascii() or not hmac.compare_digest(signature(key, body), supplied):
                return self.send_error(403)
            try:
                incoming = Event(**json.loads(body.decode("utf-8")))
                accepted = store.submit(incoming)
            except VersionMismatch:
                return self.send_error(409)
            except (ValueError, TypeError, OverflowError, RecursionError):
                return self.send_error(400)
            except sqlite3.Error:
                return self.send_error(503)
            self.send_response(202 if accepted else 200)
            self.send_header("Content-Length", "0")
            self.end_headers()

    return ThreadingHTTPServer(("127.0.0.1", port), Handler)
