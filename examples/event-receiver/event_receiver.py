"""A lifecycle event receiver: the router POSTs every agent lifecycle change to it.

Events (created, starting, running, paused, suspended, failed, moved, deleted) arrive in order and
at least once, so a receiver drops the ones it has already seen by `id`. Today's routers send
`{"events": [{id, at, tenant, name, uid, epoch, kind, phase, chunk, pool, reason}, ...]}`;
CloudEvents 1.0 bodies (one event, or a batch as a JSON array) are read too. This one prints each
event and appends it to a file; replace `handle_event` to feed billing, a dashboard or a queue.

    python3 event_receiver.py --secret-file events.secret --out events.ndjson --port 8084
"""

import argparse
import collections
import json
import os
import sys
import threading

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "_shared"))
import webhooks  # noqa: E402


def events_in(body):
    """The events of one request body, each as a flat dict with `id` and `kind`."""
    if isinstance(body, dict) and "events" in body:
        return body["events"]
    batch = body if isinstance(body, list) else [body]
    out = []
    for ce in batch:
        if ce.get("specversion") != "1.0":
            raise ValueError("neither a Basera event batch nor a CloudEvent")
        data = ce.get("data") or {}
        # The CloudEvent's own id is the one a sender keeps across retries.
        out.append({**data, "id": ce["id"], "kind": data.get("kind") or ce["type"]})
    return out


class Receiver:
    def __init__(self, out_path=None, remember=100_000):
        self.out_path = out_path
        self.remember = remember
        self.seen = collections.OrderedDict()
        self.lock = threading.Lock()

    def handle_event(self, e):
        print(f"{e['id']} {e.get('tenant')}/{e.get('name')} {e['kind']}"
              f" phase={e.get('phase')} chunk={e.get('chunk')}", flush=True)
        if self.out_path:
            with open(self.out_path, "a") as f:
                f.write(json.dumps(e) + "\n")

    def receive(self, events):
        """Handles each event not seen before; returns how many were new."""
        new = 0
        # One batch at a time, so events stay in the order the router sent them.
        with self.lock:
            for e in events:
                if e["id"] in self.seen:
                    continue
                self.handle_event(e)
                self.seen[e["id"]] = True
                if len(self.seen) > self.remember:
                    self.seen.popitem(last=False)
                new += 1
        return new


def make_server(secret, port, out_path=None):
    receiver = Receiver(out_path)

    def handle(path, headers, body):
        if secret:
            webhooks.verify(secret, headers, body)
        return 200, {"received": receiver.receive(events_in(json.loads(body)))}

    server = webhooks.json_server(handle, port)
    server.receiver = receiver
    return server


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--secret-file", help="the same secret as the router's "
                                         "--event-webhook-secret-file")
    p.add_argument("--out", help="append each new event to this file as a JSON line")
    p.add_argument("--port", type=int, default=8084)
    a = p.parse_args()
    secret = None
    if a.secret_file:
        with open(a.secret_file) as f:
            secret = f.read().strip()
    else:
        print("warning: no --secret-file, so anyone who can reach this port can send events",
              file=sys.stderr)
    print(f"event receiver on http://127.0.0.1:{a.port}", flush=True)
    make_server(secret, a.port, a.out).serve_forever()
