"""Tool-call latency through the router and straight to a chunk, from inside the network."""
import http.client, json, os, sys, time

N = int(os.environ.get("N", "500"))
secrets = "/etc/basera/secrets"
token = open(f"{secrets}/admin-token").read().strip()
secret = open(f"{secrets}/pools/shared/secret").read().strip()  # the chunk's pool
agent = sys.argv[1]
chunk = sys.argv[2]  # host:port of the chunk holding `agent`
path = f"/apis/basera.dev/v1alpha1/agents/{agent}/tools/exec"
body = json.dumps({"program": "true"}).encode()


def run(host, port, headers):
    c = http.client.HTTPConnection(host, port, timeout=30)
    xs = []
    for _ in range(N):
        t = time.perf_counter()
        c.request("POST", path, body=body, headers=headers)
        r = c.getresponse()
        r.read()
        assert r.status == 200, r.status
        xs.append((time.perf_counter() - t) * 1000)
    xs.sort()
    p = lambda q: xs[min(len(xs) - 1, int(q * len(xs)))]
    return p(0.5), p(0.95), p(0.99)


common = {"content-type": "application/json"}
router = run("127.0.0.1", 7878, {**common, "authorization": f"Bearer {token}"})
h, port = chunk.split(":")
direct = run(h, int(port), {**common, "x-basera-cluster-secret": secret, "x-basera-tenant": "default", "x-basera-principal": "bench"})
for name, (a, b, c) in (("router", router), ("direct", direct)):
    print(f"exec {name:6s} p50={a:6.2f} p95={b:6.2f} p99={c:6.2f} ms (n={N})")
print(f"router adds p50={router[0]-direct[0]:+.2f} p95={router[1]-direct[1]:+.2f} ms")
