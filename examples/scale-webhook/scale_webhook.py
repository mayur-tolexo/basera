"""A scale webhook: the router asks it to grow or shrink a pool of chunks.

The router POSTs a signed ScaleRequest, `{"apiVersion": "basera.dev/v1", "kind": "ScaleRequest",
"pool", "replicas", "add", "remove"}`: start `add` new chunks, delete the chunks named in
`remove`, so the pool ends with `replicas`. This one checks the signature, logs the request and,
with `--command`, runs your program to do it (Nomad, ECS, a VM API). The router waits 10 s
for the answer, then puts the chunks back in service: a command that takes longer must hand the
work off and return, or it may delete a chunk that holds agents again.

    python3 scale_webhook.py --secret-file scale.secret --port 8083
    python3 scale_webhook.py --secret-file scale.secret --command ./scale-my-pool.sh
"""

import argparse
import json
import os
import shlex
import subprocess
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "_shared"))
import webhooks  # noqa: E402

PROTOCOL = "basera.dev/v1"


def act(req, command):
    """Carries out one ScaleRequest; returns the HTTP status to answer with."""
    print(f"pool {req['pool']}: {req['replicas']} chunks, add {req['add']}, "
          f"remove {', '.join(req['remove']) or 'none'}", flush=True)
    if not command:
        return 200
    # Values go in the environment, never into a shell line, so chunk names can't inject.
    env = {**os.environ, "POOL": req["pool"], "REPLICAS": str(req["replicas"]),
           "ADD": str(req["add"]), "REMOVE": " ".join(req["remove"])}
    done = subprocess.run(shlex.split(command), env=env)
    # A failure answers 500: the router then undrains the chunks it named and tries later.
    return 200 if done.returncode == 0 else 500


def make_server(secret, port, command=None):
    def handle(path, headers, body):
        # A ScaleRequest names chunks to delete: never act on one that isn't signed.
        webhooks.verify(secret, headers, body)
        req = json.loads(body)
        if req.get("apiVersion") != PROTOCOL or req.get("kind") != "ScaleRequest":
            raise ValueError("not a basera.dev/v1 ScaleRequest")
        return act(req, command), None

    return webhooks.json_server(handle, port)


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--secret-file", required=True,
                   help="the same secret as the router's --scale-webhook-secret-file")
    p.add_argument("--port", type=int, default=8083)
    p.add_argument("--command", help="a program to run per request, given POOL, REPLICAS, ADD "
                                     "and REMOVE (space-separated chunk names) in its environment")
    a = p.parse_args()
    with open(a.secret_file) as f:
        secret = f.read().strip()
    print(f"scale webhook on http://127.0.0.1:{a.port}", flush=True)
    make_server(secret, a.port, a.command).serve_forever()
