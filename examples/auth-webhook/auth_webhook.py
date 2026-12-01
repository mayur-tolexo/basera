"""A verify webhook: the router asks it who owns a token it doesn't know.

The router POSTs a TokenReview, `{"apiVersion": "basera.dev/v1", "kind": "TokenReview",
"request": {"token": "..."}}`, and this answers from a JSON file of known tokens. Replace the
file lookup with a call to your own user database or API key service.

    python3 auth_webhook.py --tokens tokens.json --port 8081
"""

import argparse
import hashlib
import json
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "_shared"))
import webhooks  # noqa: E402

PROTOCOL = "basera.dev/v1"


def lookup(tokens, token):
    """The entry for `token`, stored either as itself or as `sha256:<hex>` of it."""
    return tokens.get(token) or tokens.get("sha256:" + hashlib.sha256(token.encode()).hexdigest())


def review(tokens, req):
    """The TokenReview answer for one request body."""
    if req.get("apiVersion") != PROTOCOL or req.get("kind") != "TokenReview":
        raise ValueError("not a basera.dev/v1 TokenReview")
    who = lookup(tokens, req["request"]["token"])
    if who is None:
        return {"apiVersion": PROTOCOL, "kind": "TokenReview",
                "response": {"authenticated": False}}
    return {"apiVersion": PROTOCOL, "kind": "TokenReview",
            "response": {"authenticated": True, "tenant": who["tenant"], "name": who["name"],
                         "platformAdmin": bool(who.get("platformAdmin", False)),
                         # String attributes (a team, a plan) recorded with the caller.
                         "extra": who.get("extra", {})}}


def make_server(tokens_path, port):
    def handle(path, headers, body):
        # Read on every call, so edits to the file apply at once (the router caches answers
        # for its cache_ttl anyway).
        with open(tokens_path) as f:
            tokens = json.load(f)
        return 200, review(tokens, json.loads(body))

    return webhooks.json_server(handle, port)


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--tokens", default=os.path.join(os.path.dirname(__file__), "tokens.json"))
    p.add_argument("--port", type=int, default=8081)
    a = p.parse_args()
    print(f"auth webhook on http://127.0.0.1:{a.port}, tokens from {a.tokens}", flush=True)
    make_server(a.tokens, a.port).serve_forever()
