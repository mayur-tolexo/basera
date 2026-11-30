"""A webhook receiver for the cluster e2e: appends every body, with its signature, as a line."""
import http.server
import json
import sys

out = sys.argv[1]


class Hook(http.server.BaseHTTPRequestHandler):
    def do_POST(self):
        body = self.rfile.read(int(self.headers.get("content-length", 0)))
        with open(out, "a") as f:
            f.write(json.dumps({"sig": self.headers.get("x-basera-signature"),
                                "body": body.decode()}) + "\n")
        self.send_response(200)
        self.end_headers()

    def log_message(self, *args):
        pass


http.server.ThreadingHTTPServer(("0.0.0.0", 8080), Hook).serve_forever()
