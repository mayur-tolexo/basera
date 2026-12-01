"""An admission webhook: the router asks it before an agent is created or started.

The router POSTs an AdmissionReview, `{"apiVersion": "basera.dev/v1", "kind": "AdmissionReview",
"request": {"action", "tenant", "name", "class", "need", "spec"}}`, and refuses the change unless
the answer says `allowed`. This one holds each tenant to the per-agent size and the classes in a
JSON file of limits. Replace `decide` with a call to your billing or policy service.

    python3 admission_webhook.py --limits limits.json --port 8082
"""

import argparse
import json
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "_shared"))
import webhooks  # noqa: E402

PROTOCOL = "basera.dev/v1"
MIB = 1024 * 1024


def decide(limits, req):
    """`(allowed, reason)` for one AdmissionReview request."""
    # "*" holds tenants the file doesn't name; a tenant in neither has no limits here.
    lim = limits.get(req["tenant"], limits.get("*"))
    if lim is None:
        return True, ""
    need = req["need"]
    if "maxCpuMillis" in lim and need["cpuMillis"] > lim["maxCpuMillis"]:
        return False, (f"tenant {req['tenant']} may run agents of at most "
                       f"{lim['maxCpuMillis']}m CPU; {req['name']} asks for {need['cpuMillis']}m")
    if "maxMemoryMiB" in lim and need["memoryBytes"] > lim["maxMemoryMiB"] * MIB:
        return False, (f"tenant {req['tenant']} may run agents of at most "
                       f"{lim['maxMemoryMiB']}Mi memory; {req['name']} asks for "
                       f"{need['memoryBytes'] // MIB}Mi")
    if "classes" in lim and (req.get("class") or "default") not in lim["classes"]:
        return False, (f"tenant {req['tenant']} may use the classes {', '.join(lim['classes'])}, "
                       f"not {req.get('class') or 'default'}")
    return True, ""


def review(limits, body):
    """The AdmissionReview answer for one request body."""
    if body.get("apiVersion") != PROTOCOL or body.get("kind") != "AdmissionReview":
        raise ValueError("not a basera.dev/v1 AdmissionReview")
    req = body["request"]
    allowed, reason = decide(limits, req)
    print(f"{req['action']} {req['tenant']}/{req['name']}: "
          f"{'allowed' if allowed else 'denied: ' + reason}", flush=True)
    return {"apiVersion": PROTOCOL, "kind": "AdmissionReview",
            "response": {"allowed": allowed, "reason": reason}}


def make_server(limits_path, port):
    def handle(path, headers, body):
        with open(limits_path) as f:
            limits = json.load(f)
        return 200, review(limits, json.loads(body))

    return webhooks.json_server(handle, port)


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--limits", default=os.path.join(os.path.dirname(__file__), "limits.json"))
    p.add_argument("--port", type=int, default=8082)
    a = p.parse_args()
    print(f"admission webhook on http://127.0.0.1:{a.port}, limits from {a.limits}", flush=True)
    make_server(a.limits, a.port).serve_forever()
