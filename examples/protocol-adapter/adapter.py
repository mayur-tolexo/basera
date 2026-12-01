"""A protocol adapter: a small sandbox REST API of its own, served by mapping each call onto
Basera's generic primitives (tools, the exec stream, raw files with ranges). Standard library only.

Clients authenticate to the adapter with `Authorization: Bearer $ADAPTER_KEY`. The adapter calls
Basera with its own token (BASERA_URL and BASERA_TOKEN, or the local socket), so Basera's tenant,
policies and journal still apply to every call. A sandbox here is the Basera agent of the same
name. docs/GUIDE.md, "Protocol adapters", explains the pattern.

    ADAPTER_KEY=secret python3 adapter.py           # listens on 127.0.0.1:8088
    H='Authorization: Bearer secret'; S=localhost:8088/sandboxes/demo
    curl -H "$H" -X PUT --data-binary @data.csv "$S/files?path=data.csv"
    curl -H "$H" "$S/files/list?path=."
    curl -H "$H" -N "$S/commands" -d '{"cmd": "wc -l data.csv"}'
"""

import base64
import hmac
import json
import os
import re
import sys
import urllib.parse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "python"))
from basera_client import GROUP, Basera, BaseraError  # noqa: E402

KEY = os.environ.get("ADAPTER_KEY", "")
NAME = re.compile(r"[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?")
# Headers a ranged transfer needs, passed through in each direction.
UP = ("content-length", "content-range", "range")
DOWN = ("content-length", "content-range", "accept-ranges", "last-modified")
b = Basera()


def basera(method, box, rest, body=None, headers=None):
    """Sends one request to Basera and returns the open response, for streaming."""
    conn = b._connect()
    h = dict(headers or {})
    if b.url and b.token:
        h["authorization"] = f"Bearer {b.token}"
    conn.request(method, f"{GROUP}/agents/{box}/{rest}", body=body, headers=h)
    return conn.getresponse()


class Adapter(BaseHTTPRequestHandler):
    def handle_one(self, method):
        auth = self.headers.get("authorization", "")
        if not KEY or not hmac.compare_digest(auth.encode(), f"Bearer {KEY}".encode()):
            return self.reply(401, {"error": "unauthorized"})
        url = urllib.parse.urlsplit(self.path)
        m = re.fullmatch(r"/sandboxes/([^/]+)/(files|files/list|commands)", url.path)
        # The id becomes a path segment of the call to Basera: plain names only.
        if not m or not NAME.fullmatch(m[1]):
            return self.reply(404, {"error": "not_found"})
        box, what = m[1], m[2]
        path = urllib.parse.parse_qs(url.query).get("path", ["."])[0]
        raw = "files/raw?path=" + urllib.parse.quote(path, safe="")
        try:
            if (method, what) == ("GET", "files/list"):
                out = b.tool(box, "fs_list", path=path)
                return self.reply(200, [{"name": e["name"], "type": e["type"]} for e in out["entries"]])
            if (method, what) == ("DELETE", "files"):
                b.tool(box, "fs_remove", path=path, recursive=True)
                return self.reply(204, None)
            if method in ("GET", "HEAD") and what == "files":
                return self.relay(basera(method, box, raw, headers=self.pick(UP)))
            if (method, what) == ("PUT", "files"):
                # Without a length the body would go up empty and truncate the file.
                if not self.headers.get("content-length"):
                    return self.reply(411, {"error": "content-length required"})
                return self.relay(basera("PUT", box, raw, self.body(), self.pick(UP)))
            if (method, what) == ("POST", "commands"):
                return self.run_command(box, json.loads(self.rfile.read(self.length()) or b"{}"))
        except BaseraError as e:
            return self.reply(e.status, {"error": e.code})
        except (ValueError, TypeError, AttributeError):
            return self.reply(400, {"error": "invalid_request"})
        except OSError:
            return self.reply(502, {"error": "basera_unreachable"})
        self.reply(405, {"error": "method_not_allowed"})

    def run_command(self, box, req):
        """A shell command as NDJSON text lines, from Basera's base64 exec stream."""
        if not isinstance(req.get("cmd"), str):
            return self.reply(400, {"error": "cmd is required"})
        env = [f"{k}={v}" for k, v in (req.get("envs") or {}).items()]
        call = {"program": "sh", "args": ["-c", req["cmd"]], "env": env, "cwd": req.get("cwd")}
        resp = basera("POST", box, "exec", json.dumps(call), {"content-type": "application/json"})
        if resp.status != 200:
            return self.relay(resp)
        self.send_response(200)
        self.send_header("content-type", "application/x-ndjson")
        self.end_headers()
        for line in resp:
            ev = json.loads(line)
            if "stdout" in ev or "stderr" in ev:
                k = "stdout" if "stdout" in ev else "stderr"
                ev = {k: base64.b64decode(ev[k]).decode(errors="replace")}
            elif "exit" in ev:
                ev = {"exit_code": ev["exit"]}
            self.wfile.write(json.dumps(ev).encode() + b"\n")
            self.wfile.flush()

    def relay(self, resp):
        self.send_response(resp.status)
        for k in DOWN + ("content-type",):
            if resp.getheader(k):
                self.send_header(k, resp.getheader(k))
        self.end_headers()
        while chunk := resp.read(64 * 1024):
            self.wfile.write(chunk)

    def body(self):
        n = self.length()
        while n > 0:
            chunk = self.rfile.read(min(n, 64 * 1024))
            if not chunk:
                return
            n -= len(chunk)
            yield chunk

    def length(self):
        return int(self.headers.get("content-length") or 0)

    def pick(self, names):
        return {k: self.headers[k] for k in names if self.headers.get(k)}

    def reply(self, status, body):
        self.send_response(status)
        data = b"" if body is None else json.dumps(body).encode()
        if data:
            self.send_header("content-type", "application/json")
        self.send_header("content-length", str(len(data)))
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(data)

    def do_GET(self):
        self.handle_one("GET")

    def do_HEAD(self):
        self.handle_one("HEAD")

    def do_PUT(self):
        self.handle_one("PUT")

    def do_POST(self):
        self.handle_one("POST")

    def do_DELETE(self):
        self.handle_one("DELETE")


if __name__ == "__main__":
    host, port = os.environ.get("ADAPTER_LISTEN", "127.0.0.1:8088").rsplit(":", 1)
    ThreadingHTTPServer((host, int(port)), Adapter).serve_forever()
