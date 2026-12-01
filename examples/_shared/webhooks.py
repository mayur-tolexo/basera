"""Signature checks and a tiny JSON server, shared by the webhook examples. Standard library only.

Signatures follow the Standard Webhooks spec (https://www.standardwebhooks.com): the sender sets
`webhook-id`, `webhook-timestamp` (Unix seconds) and `webhook-signature`, a space-separated list
of `v1,<base64 HMAC-SHA256 of "id.timestamp.body">`. A secret written `whsec_<base64>` is decoded
as the spec says; any other secret is used as its raw bytes, the way Basera's secret files hold it.

Today's routers sign with `X-Basera-Signature: sha256=<hex HMAC-SHA256 of the body>` instead,
which carries no timestamp and so no protection against a replayed request; `verify` accepts
both, so the examples work before and after routers move to Standard Webhooks.
"""

import base64
import hashlib
import hmac
import http.server
import json
import threading
import time

# How far a timestamp may be from now before a request counts as replayed.
TOLERANCE_SECONDS = 5 * 60


class InvalidSignature(Exception):
    pass


def _key(secret):
    if secret.startswith("whsec_"):
        return base64.b64decode(secret[len("whsec_"):])
    return secret.encode()


def sign(secret, msg_id, timestamp, body):
    """The `webhook-signature` value for `body` (bytes), as a sender computes it."""
    mac = hmac.new(_key(secret), f"{msg_id}.{timestamp}.".encode() + body, hashlib.sha256)
    return "v1," + base64.b64encode(mac.digest()).decode()


def signed_headers(secret, msg_id, body, timestamp=None):
    """Headers a Standard Webhooks sender would set; the self-tests use them."""
    ts = str(int(time.time()) if timestamp is None else timestamp)
    return {"webhook-id": msg_id, "webhook-timestamp": ts,
            "webhook-signature": sign(secret, msg_id, ts, body)}


def verify(secret, headers, body, now=None):
    """Raises InvalidSignature unless `body` carries a valid signature for `secret`.

    `headers` is any mapping with case-insensitive `get`, such as `http.server`'s.
    """
    sig = headers.get("webhook-signature")
    if sig is not None:
        msg_id, ts = headers.get("webhook-id"), headers.get("webhook-timestamp")
        if not msg_id or not ts or not (ts.isascii() and ts.isdigit()):
            raise InvalidSignature("webhook-id or webhook-timestamp missing")
        if abs((time.time() if now is None else now) - int(ts)) > TOLERANCE_SECONDS:
            raise InvalidSignature("webhook-timestamp is too old or in the future")
        want = sign(secret, msg_id, ts, body).encode()
        # Several signatures are allowed so a sender can rotate its secret.
        if any(hmac.compare_digest(want, s.encode("latin-1")) for s in sig.split()):
            return
        raise InvalidSignature("no signature matches")
    legacy = headers.get("x-basera-signature")
    if legacy is not None:
        want = ("sha256=" + hmac.new(secret.encode(), body, hashlib.sha256).hexdigest()).encode()
        if hmac.compare_digest(want, legacy.encode("latin-1")):
            return
        raise InvalidSignature("x-basera-signature does not match")
    raise InvalidSignature("the request is not signed")


def json_server(handle, port, host="127.0.0.1"):
    """An HTTP server that calls `handle(path, headers, raw_body)` for every POST.

    `handle` returns `(status, reply)`; a reply that isn't None is sent as JSON. Call
    `serve_forever()` on the result, or `start()` to run it on a background thread.
    """

    class Handler(http.server.BaseHTTPRequestHandler):
        def do_POST(self):
            body = self.rfile.read(int(self.headers.get("content-length", 0)))
            try:
                status, reply = handle(self.path, self.headers, body)
            except InvalidSignature as e:
                status, reply = 401, {"error": str(e)}
            except (ValueError, KeyError, TypeError) as e:
                status, reply = 400, {"error": f"bad request: {e}"}
            out = b"" if reply is None else json.dumps(reply).encode()
            self.send_response(status)
            self.send_header("content-type", "application/json")
            self.send_header("content-length", str(len(out)))
            self.end_headers()
            self.wfile.write(out)

        def log_message(self, *args):
            pass

    return http.server.ThreadingHTTPServer((host, port), Handler)


def start(server):
    """Runs `server` on a daemon thread and returns its base URL."""
    threading.Thread(target=server.serve_forever, daemon=True).start()
    host, port = server.server_address[:2]
    return f"http://{host}:{port}"


def post(url, body, headers=None):
    """POSTs `body` (bytes or a JSON value) and returns `(status, parsed reply or None)`."""
    import urllib.error
    import urllib.request

    data = body if isinstance(body, bytes) else json.dumps(body).encode()
    req = urllib.request.Request(url, data=data, method="POST",
                                 headers={"content-type": "application/json", **(headers or {})})
    try:
        with urllib.request.urlopen(req, timeout=5) as r:
            status, raw = r.status, r.read()
    except urllib.error.HTTPError as e:
        with e:
            status, raw = e.code, e.read()
    return status, (json.loads(raw) if raw else None)


if __name__ == "__main__":
    # Sends one signed request, as the router would: for trying an example by hand.
    import argparse
    import uuid

    p = argparse.ArgumentParser(description="POST a JSON body signed like a Basera webhook")
    p.add_argument("--secret-file", required=True)
    p.add_argument("url")
    p.add_argument("body", help="the JSON body")
    a = p.parse_args()
    with open(a.secret_file) as f:
        secret = f.read().strip()
    raw = json.dumps(json.loads(a.body)).encode()
    status, reply = post(a.url, raw, signed_headers(secret, "msg_" + uuid.uuid4().hex, raw))
    print(status, "" if reply is None else json.dumps(reply))
