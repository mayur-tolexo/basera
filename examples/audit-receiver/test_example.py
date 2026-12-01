"""Starts the audit receiver on a free port and sends it signed batches, as Basera would."""

import http.server
import json
import os
import sys
import tempfile
import threading
import unittest

here = os.path.dirname(os.path.abspath(__file__))
sys.path[:0] = [here, os.path.join(here, "..", "_shared")]
import audit_receiver  # noqa: E402
import webhooks  # noqa: E402

SECRET = "whsec_c2VjcmV0LWZvci10aGUtYXVkaXQtdGVzdA=="


def event(seq, kind="tool_call", extra=None):
    """An audit event as Basera sends it."""
    return {
        "specversion": "1.0", "id": f"u1:{seq}", "source": "basera://node-1/acme/researcher",
        "type": f"dev.basera.agent.{kind}", "subject": "researcher",
        "time": "2026-12-01T10:00:00.000000Z", "datacontenttype": "application/json",
        "data": {"agent": "researcher", "uid": "u1", "tenant": "acme", "seq": seq,
                 "principal": {"id": "oidc:alice", "kind": "oidc", "extra": extra or {}},
                 "detail": {"tool": "exec", "input": {"program": "ls"}}},
    }


def signed(body, msg_id="audit-1-2"):
    raw = json.dumps(body).encode()
    return raw, webhooks.signed_headers(SECRET, msg_id, raw)


class AuditReceiver(unittest.TestCase):
    def setUp(self):
        d = tempfile.TemporaryDirectory()
        self.addCleanup(d.cleanup)
        self.out = os.path.join(d.name, "audit.jsonl")
        self.forwarded = []
        self.server = audit_receiver.make_server(SECRET, 0, self.out, self.forward_target())
        self.addCleanup(self.server.server_close)
        self.addCleanup(self.server.shutdown)
        self.url = webhooks.start(self.server)

    def forward_target(self):
        got = self.forwarded

        class Sink(http.server.BaseHTTPRequestHandler):
            def do_POST(self):
                got.append(json.loads(self.rfile.read(int(self.headers["content-length"]))))
                self.send_response(204)
                self.end_headers()

            def log_message(self, *args):
                pass

        sink = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Sink)
        threading.Thread(target=sink.serve_forever, daemon=True).start()
        self.addCleanup(sink.server_close)
        self.addCleanup(sink.shutdown)
        return "http://127.0.0.1:%d/" % sink.server_address[1]

    def written(self):
        with open(self.out) as f:
            return [json.loads(line) for line in f]

    def test_a_signed_batch_is_stored_in_order_with_your_fields(self):
        status, r = webhooks.post(self.url, *signed([event(1, extra={"team": "red"}),
                                                     event(2, "phase_changed")]))
        self.assertEqual((status, r), (200, {"received": 2}))
        got = self.written()
        self.assertEqual([e["id"] for e in got], ["u1:1", "u1:2"])
        self.assertEqual(got[0]["team"], "red")
        self.assertIn("received_at", got[0])
        self.assertEqual([e["id"] for e in self.forwarded], ["u1:1", "u1:2"])

    def test_a_redelivered_event_is_dropped(self):
        webhooks.post(self.url, *signed([event(1)]))
        _, r = webhooks.post(self.url, *signed([event(1), event(2)], "audit-1-3"))
        self.assertEqual(r, {"received": 1})
        self.assertEqual([e["id"] for e in self.written()], ["u1:1", "u1:2"])

    def test_unsigned_or_wrongly_signed_is_refused(self):
        self.assertEqual(webhooks.post(self.url, [event(1)])[0], 401)
        raw = json.dumps([event(1)]).encode()
        bad = webhooks.signed_headers("another-secret", "audit-1-1", raw)
        self.assertEqual(webhooks.post(self.url, raw, bad)[0], 401)

    def test_something_else_is_a_bad_request(self):
        self.assertEqual(webhooks.post(self.url, *signed({"journal": []}))[0], 400)

    def test_the_summary_line_names_who_did_what(self):
        self.assertEqual(audit_receiver.summary(event(1)),
                         "2026-12-01T10:00:00.000000Z acme/researcher tool_call exec "
                         "by oidc:alice (oidc)")


if __name__ == "__main__":
    unittest.main(verbosity=2)
