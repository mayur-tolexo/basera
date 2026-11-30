"""A controller for the Notebook kind in notebook.yaml, in about 60 lines.

It watches notebooks, gives each one an agent, runs its setup inside the agent's sandbox, and
writes the outcome to the notebook's status. That is the whole extension pattern: a
ResourceDefinition for the data, a watch for the events, the tools for the work, /status for the
result. Basera needs no change.

It talks to the daemon's local socket, which is a platform admin: writing /status needs one.

    basera apply -f notebook.yaml
    python3 notebook_controller.py         # Ctrl-C to stop
    basera get notebooks stats -o yaml     # status.phase: Ready, status.output: 1,234,567
"""

import json
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "python"))
from basera_client import Basera, BaseraError, _UnixConnection  # noqa: E402

NOTEBOOKS = "/apis/example.com/v1/notebooks"
b = Basera()


def watch(path):
    """Yields {type, object} for every current object, then for every change."""
    conn = _UnixConnection(b.socket_path, timeout=None)
    conn.request("GET", path + "?watch=true")
    resp = conn.getresponse()
    for raw in resp:
        line = raw.decode().strip()
        if line.startswith("data:"):
            yield json.loads(line[5:])


def reconcile(nb):
    name = nb["metadata"]["name"]
    if nb.get("status", {}).get("observedGeneration") == nb["metadata"]["generation"]:
        return  # already done for this spec
    agent = f"nb-{name}"
    # The agent layer opens PyPI only; everything else stays unreachable.
    b.agent(agent, policy={"net": [{"proto": "tcp", "port": 443, "host": "pypi.org"},
                                   {"proto": "tcp", "port": 443, "host": "files.pythonhosted.org"}]})
    spec = nb["spec"]
    try:
        # A sandboxed agent installs into its workspace; the package list was schema-checked.
        if spec["packages"]:
            pip = b.exec(agent, "python3", "-m", "pip", "install", "--quiet", "--target", "/workspace/lib", *spec["packages"])
            if pip["exit_code"] != 0:
                raise RuntimeError("pip failed: " + pip["stderr"].strip()[-500:])
        out = b.tool(agent, "interpreter_run", code="import sys; sys.path.insert(0, '/workspace/lib')\n" + spec.get("setup", ""))
        status = {"phase": "Failed" if out["error"] else "Ready", "agent": agent,
                  "output": out["stdout"].strip(), "error": out["error"]}
    except (BaseraError, RuntimeError) as e:
        status = {"phase": "Failed", "agent": agent, "error": str(e)}
    status["observedGeneration"] = nb["metadata"]["generation"]
    b.request("PUT", f"{NOTEBOOKS}/{name}/status",
              {"status": status, "metadata": {"resourceVersion": nb["metadata"]["resourceVersion"]}})
    print(f"notebook/{name}: {status['phase']}", flush=True)


def main():
    for event in watch(NOTEBOOKS):
        if event["type"] == "DELETED":
            try:
                b.request("DELETE", f"/apis/basera.dev/v1alpha1/agents/nb-{event['object']['metadata']['name']}")
            except BaseraError:
                pass
            continue
        try:
            reconcile(event["object"])
        except BaseraError as e:
            if e.status != 409:  # 409: the object changed meanwhile, and its new version is on the way
                print(f"error: {e}", file=sys.stderr)


if __name__ == "__main__":
    main()
