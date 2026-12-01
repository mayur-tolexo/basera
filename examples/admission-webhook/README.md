# Admission webhook

An admission webhook lets your own service say yes or no before an agent is created or started
(created running, resumed, or woken by a call). Billing, quotas and policy usually live here.

Basera already enforces each tenant's Quota (`maxAgents`, `maxRunning`) across the cluster. This
example adds what a Quota doesn't cover: a per-tenant limit on how big one agent may be, and which
classes the tenant may use. Limits come from [`limits.json`](limits.json); `"*"` holds every
tenant the file doesn't name.

```json
{
  "acme": {"maxCpuMillis": 2000, "maxMemoryMiB": 4096, "classes": ["default", "data"]},
  "*": {"maxCpuMillis": 500, "maxMemoryMiB": 512}
}
```

## Run it

```sh
python3 examples/admission-webhook/admission_webhook.py --limits examples/admission-webhook/limits.json --port 8082
```

Send it the request a router would, for an agent asking for 4 CPUs:

```sh
curl -s localhost:8082 -d '{"apiVersion":"basera.dev/v1","kind":"AdmissionReview","request":{"action":"create","tenant":"acme","name":"big","class":null,"need":{"cpuMillis":4000,"memoryBytes":268435456},"spec":{}}}'
```

```json
{"apiVersion": "basera.dev/v1", "kind": "AdmissionReview", "response": {"allowed": false, "reason": "tenant acme may run agents of at most 2000m CPU; big asks for 4000m"}}
```

The webhook also logs each decision:

```text
create acme/big: denied: tenant acme may run agents of at most 2000m CPU; big asks for 4000m
```

The caller gets `403 admission_denied` with that reason, and nothing is left behind.

## Plug it into a cluster

```toml
[[admission.webhook]]
url = "http://admission-webhook.internal:8082"
timeout = "200ms"
fail_mode = "open"        # if the webhook is down, allow; "closed" refuses instead
cache_ttl = "0s"          # ask every time; a few seconds saves calls for repeated wakes
actions = ["create", "start"]
```

## Test it

```sh
python3 examples/admission-webhook/test_example.py
```

## Make it yours

- Replace `decide` with a call to your billing service, for example to refuse tenants with no
  credit.
- `request.spec` is the whole agent spec, so you can check images, environment or network grants.
- To limit how many agents a tenant runs in total, prefer the built-in Quota: it is enforced in
  the router and needs no webhook.
