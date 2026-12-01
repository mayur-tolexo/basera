"""Starts the scale webhook on a free port and sends it signed ScaleRequests, as a router would."""

import json
import os
import shlex
import sys
import tempfile
import unittest

here = os.path.dirname(os.path.abspath(__file__))
sys.path[:0] = [here, os.path.join(here, "..", "_shared")]
import scale_webhook  # noqa: E402
import webhooks  # noqa: E402

SECRET = "a-test-scale-secret"
REQ = {"apiVersion": "basera.dev/v1", "kind": "ScaleRequest", "pool": "shared",
       "replicas": 2, "add": 0, "remove": ["chunk-a", "chunk-b"]}


def signed(body, secret=SECRET):
    raw = json.dumps(body).encode()
    return raw, webhooks.signed_headers(secret, "msg_1", raw)


class ScaleWebhook(unittest.TestCase):
    def serve(self, command=None):
        server = scale_webhook.make_server(SECRET, 0, command)
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        return webhooks.start(server)

    def test_signed_request_is_accepted(self):
        url = self.serve()
        self.assertEqual(webhooks.post(url, *signed(REQ))[0], 200)

    def test_old_style_signature_is_accepted(self):
        import hashlib
        import hmac
        raw = json.dumps(REQ).encode()
        sig = "sha256=" + hmac.new(SECRET.encode(), raw, hashlib.sha256).hexdigest()
        self.assertEqual(webhooks.post(self.serve(), raw, {"x-basera-signature": sig})[0], 200)

    def test_unsigned_or_wrongly_signed_is_refused(self):
        url = self.serve()
        self.assertEqual(webhooks.post(url, REQ)[0], 401)
        self.assertEqual(webhooks.post(url, *signed(REQ, "another-secret"))[0], 401)

    def test_a_replayed_request_is_refused(self):
        raw = json.dumps(REQ).encode()
        old = webhooks.signed_headers(SECRET, "msg_1", raw, timestamp=1_000_000_000)
        self.assertEqual(webhooks.post(self.serve(), raw, old)[0], 401)

    def test_the_command_gets_the_request_in_its_environment(self):
        with tempfile.TemporaryDirectory() as d:
            out = os.path.join(d, "env.json")
            script = ("import json, os; json.dump({k: os.environ[k] for k in "
                      f"['POOL', 'REPLICAS', 'ADD', 'REMOVE']}}, open({out!r}, 'w'))")
            url = self.serve(shlex.join([sys.executable, "-c", script]))
            self.assertEqual(webhooks.post(url, *signed(REQ))[0], 200)
            with open(out) as f:
                self.assertEqual(json.load(f), {"POOL": "shared", "REPLICAS": "2", "ADD": "0",
                                                "REMOVE": "chunk-a chunk-b"})

    def test_a_failing_command_answers_500(self):
        url = self.serve(shlex.join([sys.executable, "-c", "raise SystemExit(3)"]))
        self.assertEqual(webhooks.post(url, *signed(REQ))[0], 500)


if __name__ == "__main__":
    unittest.main(verbosity=2)
