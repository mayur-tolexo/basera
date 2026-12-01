"""An audit receiver: Basera sends it every agent's audit trail, the record of who did what.

Each delivery is a batch of CloudEvents 1.0 (`application/cloudevents-batch+json`), signed the
Standard Webhooks way. An event looks like

    {"specversion": "1.0", "id": "<uid>:<seq>", "source": "basera://<node>/<tenant>/<agent>",
     "type": "dev.basera.agent.tool_call", "subject": "<agent>", "time": "...",
     "data": {"agent", "uid", "tenant", "seq", "principal": {"id", "kind", "extra"}, "detail"}}

Deliveries are in order and at least once, so this drops events it has seen by `id`. It checks
the signature, adds fields of its own (`enrich`), prints a line per event, appends it to a JSON
lines file, and can forward it to another URL. Standard library only.

    python3 audit_receiver.py --secret-file audit.secret --out audit.jsonl --port 8085
"""

import argparse
import collections
import datetime
import json
import os
import sys
import threading
import urllib.request

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "_shared"))
import webhooks  # noqa: E402


def events_in(body):
    """The CloudEvents of one request body: a batch (a JSON array) or a single event."""
    batch = body if isinstance(body, list) else [body]
    for ce in batch:
        if not isinstance(ce, dict) or ce.get("specversion") != "1.0" or "id" not in ce:
            raise ValueError("not a CloudEvent")
    return batch


def enrich(event):
    """Adds your own fields before the event is stored. Change this to suit your system."""
    principal = event.get("data", {}).get("principal", {})
    return {
        **event,
        "received_at": datetime.datetime.now(datetime.timezone.utc).isoformat(),
        # A detail an authenticator added (OIDC claim, verify webhook extra, token label),
        # lifted to the top so a log search can filter on it.
        "team": principal.get("extra", {}).get("team"),
    }


def summary(event):
    data = event.get("data", {})
    who = data.get("principal", {})
    kind = event["type"].removeprefix("dev.basera.agent.")
    detail = data.get("detail", {})
    what = detail.get("tool") or detail.get("program") or detail.get("phase") or ""
    return f"{event.get('time', '')} {data.get('tenant')}/{event.get('subject')} {kind} {what} " \
           f"by {who.get('id')} ({who.get('kind')})".rstrip()


class Receiver:
    def __init__(self, out_path=None, forward=None, remember=100_000):
        self.out_path = out_path
        self.forward = forward
        self.remember = remember
        self.seen = collections.OrderedDict()
        self.lock = threading.Lock()

    def handle_event(self, event):
        print(summary(event), flush=True)
        if self.out_path:
            with open(self.out_path, "a") as f:
                f.write(json.dumps(event) + "\n")
        if self.forward:
            req = urllib.request.Request(self.forward, data=json.dumps(event).encode(),
                                         method="POST",
                                         headers={"content-type": "application/json"})
            with urllib.request.urlopen(req, timeout=5):
                pass

    def receive(self, events):
        """Handles each event not seen before; returns how many were new."""
        new = 0
        # One batch at a time, so events stay in the order Basera sent them.
        with self.lock:
            for e in events:
                if e["id"] in self.seen:
                    continue
                self.handle_event(enrich(e))
                self.seen[e["id"]] = True
                if len(self.seen) > self.remember:
                    self.seen.popitem(last=False)
                new += 1
        return new


def make_server(secret, port, out_path=None, forward=None):
    receiver = Receiver(out_path, forward)

    def handle(path, headers, body):
        if secret:
            webhooks.verify(secret, headers, body)
        return 200, {"received": receiver.receive(events_in(json.loads(body)))}

    server = webhooks.json_server(handle, port)
    server.receiver = receiver
    return server


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--secret-file", help="the same secret as the sink's secret_file (or the "
                                         "router's --event-webhook-secret-file)")
    p.add_argument("--out", help="append each new event to this file as a JSON line")
    p.add_argument("--forward", help="also POST each new event to this URL")
    p.add_argument("--port", type=int, default=8085)
    a = p.parse_args()
    secret = None
    if a.secret_file:
        with open(a.secret_file) as f:
            secret = f.read().strip()
    else:
        print("warning: no --secret-file, so anyone who can reach this port can send events",
              file=sys.stderr)
    print(f"audit receiver on http://127.0.0.1:{a.port}", flush=True)
    make_server(secret, a.port, a.out, a.forward).serve_forever()
