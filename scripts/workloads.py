"""Real workloads against a running Basera, to catch what synthetic benchmarks miss.

Each workload is something an agent platform does every day (a build, an install, running out
of memory, filling a disk, suspending mid-work), with an assertion on what a caller should see
and a timing. Agents are created fresh and always deleted.

    BASERA_URL=http://basera:7878 BASERA_TOKEN=... python3 scripts/workloads.py [names...]

Environment: BASERA_CLASS (default `default`), WORKLOAD_REF (git ref for `rust`, default `main`),
DAX_MEMORY (default `12Gi`). Exits 1 when any workload fails; prints one JSON line per workload.
"""
import http.client, json, os, sys, time, urllib.parse, uuid

URL = urllib.parse.urlparse(os.environ.get("BASERA_URL", "http://127.0.0.1:7878"))
TOKEN = os.environ.get("BASERA_TOKEN", "")
CLASS = os.environ.get("BASERA_CLASS", "default")
AGENTS = "/apis/basera.dev/v1alpha1/agents"
DEBIAN = "docker.io/library/debian:bookworm-slim"


def call(method, path, body=None, timeout=900):
    conn = (http.client.HTTPSConnection if URL.scheme == "https" else http.client.HTTPConnection)(
        URL.hostname, URL.port or (443 if URL.scheme == "https" else 80), timeout=timeout)
    headers = {"authorization": f"Bearer {TOKEN}", "content-type": "application/json"}
    conn.request(method, path, body=None if body is None else json.dumps(body), headers=headers)
    r = conn.getresponse()
    raw = r.read()
    try:
        return r.status, json.loads(raw or b"{}")
    except ValueError:
        return r.status, {"raw": raw[:300].decode(errors="replace")}


class Agent:
    def __init__(self, spec, name=None):
        self.name = name or f"wl-{uuid.uuid4().hex[:8]}"
        spec = {"class": CLASS, "state": "Running", **spec}
        st, out = call("PUT", f"{AGENTS}/{self.name}", {"apiVersion": "basera.dev/v1alpha1", "kind": "Agent",
                                                      "metadata": {"name": self.name}, "spec": spec})
        assert st < 300, f"create {st} {out}"

    def tool(self, tool, inp, timeout=900):
        return call("POST", f"{AGENTS}/{self.name}/tools/{tool}", inp, timeout)

    def sh(self, script, timeout_ms=600_000):
        st, out = self.tool("exec", {"program": "sh", "args": ["-c", script], "timeout_ms": timeout_ms},
                            timeout_ms / 1000 + 60)
        return st, out

    def ok(self, script, **kw):
        st, out = self.sh(script, **kw)
        assert st == 200 and out.get("exit_code") == 0, f"{script[:60]!r}: {st} {json.dumps(out)[-600:]}"
        return out["stdout"]

    def status(self):
        return call("GET", f"{AGENTS}/{self.name}")[1].get("status", {})

    def put_state(self, state):
        st, obj = call("GET", f"{AGENTS}/{self.name}")
        obj["spec"]["state"] = state
        st, out = call("PUT", f"{AGENTS}/{self.name}", obj)
        assert st < 300, f"{state}: {st} {out}"

    def delete(self):
        call("DELETE", f"{AGENTS}/{self.name}")


def oom():
    """An agent out of memory is killed and reported; agents beside it keep running."""
    bystander = Agent({"resources": {"memory": "256Mi"}})
    hog = Agent({"image": DEBIAN, "resources": {"memory": "256Mi"}})
    try:
        st, p = bystander.tool("process_start", {"program": "sleep", "args": ["3600"]})
        assert st == 200, p
        st, out = hog.tool("exec", {"program": "sh", "args": ["-c", "head -c 2G /dev/zero | tail > /dev/null"]}, 120)
        assert st != 200 or out.get("exit_code") != 0, f"the hog finished: {out}"
        deadline = time.time() + 15  # the reason is recorded just after the call fails
        while "OOMKilled" not in hog.status().get("message", "") and out.get("exit_code") != 137:
            assert time.time() < deadline, f"no OOMKilled: {hog.status()} {out}"
            time.sleep(0.5)
        time.sleep(5)
        st, g = bystander.tool("process_get", {"process_id": p["process_id"]})
        assert st == 200 and g.get("state", g.get("status")) in ("running", "Running"), f"bystander: {g}"
        assert hog.ok("echo back") == "back\n", "the killed agent comes back on its next call"
    finally:
        hog.delete(); bystander.delete()


def disk():
    """Writing past `resources.disk` fails with ENOSPC; the agent and its files are fine."""
    a = Agent({"resources": {"disk": "1Gi"}})
    try:
        a.ok("echo keep > /workspace/keep")
        st, out = a.sh("dd if=/dev/zero of=/workspace/big bs=1M count=2048 2>&1; echo rc=$?")
        assert "No space left" in out.get("stdout", ""), out
        a.ok("rm /workspace/big")
        assert a.ok("cat /workspace/keep") == "keep\n"
    finally:
        a.delete()


def suspend():
    """A process survives suspend and resume with its memory."""
    a = Agent({"image": DEBIAN})
    try:
        st, p = a.tool("process_start", {"program": "sh", "args": ["-c", "i=0; while :; do i=$((i+1)); echo $i > /tmp/n; sleep 0.2; done"]})
        assert st == 200, p
        time.sleep(2)
        a.put_state("Suspended")
        deadline = time.time() + 120
        while a.status().get("phase") != "Suspended":
            assert time.time() < deadline, a.status()
            time.sleep(1)
        a.put_state("Running")
        before = int(a.ok("cat /tmp/n"))
        time.sleep(1)
        after = int(a.ok("cat /tmp/n"))
        assert after > before > 5, f"counter {before} -> {after}"
    finally:
        a.delete()


def fork():
    """Two agents forked from a named snapshot start with its files."""
    a = Agent({"image": DEBIAN})
    forks = []
    try:
        a.ok("echo base > /workspace/f")
        st, s = call("POST", f"{AGENTS}/{a.name}/snapshots", {"name": "wl"})
        assert st < 300, s
        for _ in range(2):
            f = Agent({"image": DEBIAN, "state": "Suspended", "from": {"agent": a.name, "snapshot": "wl"}})
            forks.append(f)
            f.put_state("Running")
            assert f.ok("cat /workspace/f") == "base\n"
    finally:
        for f in forks:
            f.delete()
        a.delete()


def egress():
    """A granted host answers, any other is refused."""
    a = Agent({"image": "docker.io/library/python:3.12-slim", "policy": {"net": [{"preset": "pypi"}]}})
    try:
        a.ok("python3 -c \"import urllib.request; urllib.request.urlopen('https://pypi.org/simple/pip/', timeout=30)\"")
        st, out = a.sh("python3 -c \"import urllib.request; urllib.request.urlopen('https://example.com', timeout=15)\"")
        assert out.get("exit_code") != 0, f"example.com was reachable: {out}"
    finally:
        a.delete()


def pip():
    """pip installs a scientific stack and runs it."""
    a = Agent({"image": "docker.io/library/python:3.12-slim", "root": True,
               "policy": {"net": [{"preset": "pypi"}]}, "resources": {"cpu": "2", "memory": "2Gi"}})
    try:
        a.ok("pip install -q numpy pandas && python3 -c 'import pandas, numpy; print(pandas.DataFrame(numpy.ones((3,3))).sum().sum())'")
    finally:
        a.delete()


def npm():
    """npm installs a project and requires it."""
    a = Agent({"image": "docker.io/library/node:22-slim", "root": True,
               "policy": {"net": [{"preset": "npm"}]}, "resources": {"cpu": "2", "memory": "2Gi"}})
    try:
        a.ok("cd /tmp && npm init -y >/dev/null && npm install --silent express@4 typescript && node -e \"require('express'); console.log('ok')\" && npx tsc --version")
    finally:
        a.delete()


def rust():
    """Builds and unit-tests this repository's core crates: a large compile in a root agent."""
    ref = os.environ.get("WORKLOAD_REF", "main")
    a = Agent({"image": "docker.io/library/rust:1-slim-bookworm", "root": True,
               "policy": {"net": [{"preset": "internet"}]}, "resources": {"cpu": "4", "memory": "6Gi", "disk": "20Gi"}})
    try:
        a.ok("apt-get update -qq && apt-get install -y -qq git >/dev/null && "
             f"git clone -q --depth 1 --branch {ref} https://github.com/mayur-tolexo/basera /workspace/src && "
             "cd /workspace/src && cargo test -q -p basera-api -p basera-linux --lib 2>&1 | tail -5", timeout_ms=1_500_000)
    finally:
        a.delete()


def dax():
    """ComputeSDK's Dax workload: clone, install and typecheck a large TypeScript repo."""
    a = Agent({"image": DEBIAN, "root": True, "policy": {"net": [{"preset": "internet"}]},
               "resources": {"cpu": "8", "memory": os.environ.get("DAX_MEMORY", "12Gi"), "disk": "20Gi"}})
    try:
        out = a.ok("apt-get update -qq && apt-get install -y -qq curl >/dev/null && "
                   "curl -fsSL https://raw.githubusercontent.com/computesdk/benchmarks/master/benchmarks/scripts/dax-benchmark.sh -o /tmp/dax.sh && "
                   "bash /tmp/dax.sh 2>&1 | grep -E 'BENCH_PHASE|BENCH_FAIL'", timeout_ms=900_000)
        assert "BENCH_FAIL" not in out, out
        print(out, file=sys.stderr)
    finally:
        a.delete()


ALL = {f.__name__: f for f in (oom, disk, suspend, fork, egress, pip, npm, rust, dax)}
DEFAULT = ["oom", "disk", "suspend", "fork", "egress", "pip", "npm"]

if __name__ == "__main__":
    failed = 0
    for name in sys.argv[1:] or DEFAULT:
        t = time.time()
        try:
            ALL[name]()
            ok, detail = True, ""
        except Exception as e:  # noqa: BLE001 - every failure is a result
            ok, detail = False, str(e)[-800:]
            failed += 1
        print(json.dumps({"workload": name, "ok": ok, "seconds": round(time.time() - t, 1), "detail": detail}), flush=True)
    sys.exit(1 if failed else 0)
