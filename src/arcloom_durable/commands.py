"""Loopback-only control endpoint. A credential is scoped to one Store and granted tasks."""

from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import secrets


def management(store, token, permitted, port=0, *, operations=()):
    """Opt in to sensitive operations individually. Each call also needs a task-specific grant."""
    from .types import Event
    from datetime import datetime, timezone

    extra = frozenset(operations)
    if extra - {"create", "result", "failures", *("signal/" + kind for kind in store.workflow.signals)}:
        raise ValueError("Unknown management operation")
    actions = {"status", "cancel", "pause", "resume"} | extra
    if not isinstance(token, str) or not token.isascii() or len(token) < 32 or not callable(permitted):
        raise ValueError("Supply a dedicated token and an authorization function")

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def do_POST(self):
            self.connection.settimeout(5)
            if self.path != "/tasks":
                return self.send_error(404)
            supplied = self.headers.get("Authorization", "")
            if not supplied.isascii() or not secrets.compare_digest(supplied, "Bearer " + token):
                return self.send_error(403)
            try:
                length = int(self.headers.get("Content-Length", ""))
                if not 0 < length <= 2048 or "Transfer-Encoding" in self.headers:
                    return self.send_error(413)
                payload = json.loads(self.rfile.read(length))
                key, action = payload["id"], payload["action"]
                if not isinstance(key, str) or not key.strip() or action not in actions:
                    return self.send_error(400)
                if permitted(key, action) is not True:
                    return self.send_error(403)
                if action == "create" or action.startswith("signal/"):
                    kind = store.workflow.start_kind if action == "create" else action.split("/", 1)[1]
                    event = Event(store.tenant, store.source, payload["event_id"], kind,
                                  payload["occurred_at"], key, payload.get("payload", {}))
                    if event.instant > datetime.now(timezone.utc):
                        return self.send_error(400)
                    response = {"changed": store.submit(event)}
                elif action == "result":
                    job = store.status(key)["job"] or {}
                    response = {"ready": job.get("status") == "finished"}
                    if response["ready"]:
                        value = job.get("result") or {}
                        response.update(status=value.get("status"), answer=value.get("answer"))
                elif action == "failures":
                    state = store.status(key)
                    response = {"errors": [
                        {"queue": queue, "row": item["id"], "code": item["error"],
                         "attempts": item["attempts"]}
                        for queue in ("inbox", "outbox") for item in state[queue] if item["error"]
                    ], "unresolved": len(state["unresolved"])}
                elif action == "status":
                    state = store.status(key)
                    response = {"status": (state["job"] or {}).get("status"), "control": state["control"],
                                "attempts": len(state["runs"]), "unresolved": len(state["unresolved"])}
                else:
                    response = {"changed": store.command(key, action)}
            except (ValueError, KeyError, TypeError, RecursionError):
                return self.send_error(400)
            encoded = json.dumps(response).encode()
            self.send_response(200)
            self.send_header("Cache-Control", "no-store")
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(encoded)))
            self.end_headers()
            self.wfile.write(encoded)

    return ThreadingHTTPServer(("127.0.0.1", port), Handler)
