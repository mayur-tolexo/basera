"""Starts the event receiver on a free port and sends it event batches, as a router would."""

import json
import os
import sys
import tempfile
import unittest

here = os.path.dirname(os.path.abspath(__file__))
sys.path[:0] = [here, os.path.join(here, "..", "_shared")]
import event_receiver  # noqa: E402
import webhooks  # noqa: E402

SECRET = "a-test-event-secret"


def event(i, kind):
    """A lifecycle event as the router sends it: a CloudEvent around the event's fields."""
    data = {"id": i, "at": "2026-12-01T10:00:00Z", "tenant": "acme", "name": "a1", "uid": "u1",
            "epoch": 1, "kind": kind, "phase": kind.capitalize(), "chunk": "chunk-a",
            "pool": "shared", "reason": None}
    return {"specversion": "1.0", "id": str(i), "source": "basera://basera/acme/a1",
            "type": f"dev.basera.agent.{kind}", "subject": "a1", "time": data["at"],
            "datacontenttype": "application/json", "data": data}


def signed(body):
    raw = json.dumps(body).encode()
    return raw, webhooks.signed_headers(SECRET, "msg_1", raw)


class EventReceiver(unittest.TestCase):
    def setUp(self):
        d = tempfile.TemporaryDirectory()
        self.addCleanup(d.cleanup)
        self.out = os.path.join(d.name, "events.ndjson")
        self.server = event_receiver.make_server(SECRET, 0, self.out)
        self.addCleanup(self.server.server_close)
        self.addCleanup(self.server.shutdown)
        self.url = webhooks.start(self.server)

    def written(self):
        with open(self.out) as f:
            return [json.loads(line) for line in f]

    def test_a_batch_is_handled_in_order(self):
        status, r = webhooks.post(self.url, *signed([event(1, "created"), event(2, "running")]))
        self.assertEqual((status, r), (200, {"received": 2}))
        self.assertEqual([(e["id"], e["kind"]) for e in self.written()],
                         [("1", "created"), ("2", "running")])

    def test_a_redelivered_event_is_dropped(self):
        webhooks.post(self.url, *signed([event(1, "created")]))
        _, r = webhooks.post(self.url, *signed([event(1, "created"), event(2, "running")]))
        self.assertEqual(r, {"received": 1})
        self.assertEqual([e["id"] for e in self.written()], ["1", "2"])

    def test_a_single_event_is_read_too(self):
        ce = event(7, "suspended")
        self.assertEqual(webhooks.post(self.url, *signed(ce))[1], {"received": 1})
        self.assertEqual(webhooks.post(self.url, *signed([ce]))[1], {"received": 0})
        self.assertEqual(self.written()[0]["kind"], "suspended")

    def test_unsigned_is_refused(self):
        self.assertEqual(webhooks.post(self.url, [event(1, "created")])[0], 401)

    def test_an_unknown_body_is_a_bad_request(self):
        self.assertEqual(webhooks.post(self.url, *signed({"hello": "world"}))[0], 400)


if __name__ == "__main__":
    unittest.main(verbosity=2)
