"""Webhooks for the cluster e2e: each delivery (a CloudEvents batch) is appended as a line with its
Standard Webhooks headers; /admit answers admission reviews."""
import http.server
import json
import sys

out = sys.argv[1]


class Hook(http.server.BaseHTTPRequestHandler):
    def do_POST(self):
        body = self.rfile.read(int(self.headers.get("content-length", 0)))
        if self.path == "/admit":
            # An admission webhook: names starting with "deny-" are refused.
            name = json.loads(body)["request"]["name"]
            answer = {"apiVersion": "basera.dev/v1", "kind": "AdmissionReview",
                      "response": {"allowed": not name.startswith("deny-"),
                                   "reason": "the e2e admission webhook refuses deny-*"}}
            out_body = json.dumps(answer).encode()
            self.send_response(200)
            self.send_header("content-type", "application/json")
            self.send_header("content-length", str(len(out_body)))
            self.end_headers()
            self.wfile.write(out_body)
            return
        with open(out, "a") as f:
            f.write(json.dumps({"id": self.headers.get("webhook-id"),
                                "ts": self.headers.get("webhook-timestamp"),
                                "sig": self.headers.get("webhook-signature"),
                                "body": body.decode()}) + "\n")
        self.send_response(200)
        self.end_headers()

    def log_message(self, *args):
        pass


http.server.ThreadingHTTPServer(("0.0.0.0", 8080), Hook).serve_forever()
