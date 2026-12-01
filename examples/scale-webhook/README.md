# Scale webhook

A Basera cluster keeps a few empty chunks warm in each scaled pool, so new agents never wait for a
machine. (A chunk is one `baserad` process, usually a pod, that holds many agents.) On Kubernetes
the router resizes the chunk Deployment itself. Anywhere else, it sends a scale webhook a
`ScaleRequest` and your service starts or deletes the machines:

```json
{"apiVersion": "basera.dev/v1", "kind": "ScaleRequest", "pool": "shared", "replicas": 2, "add": 0, "remove": ["chunk-7f2c"]}
```

Start `add` new chunks and delete the ones named in `remove`, so the pool ends with `replicas`.
The router names only chunks it has already drained, so deleting them loses no running agent.

This example checks the request's signature, logs it, and with `--command` runs your program to
do the work. A request without a valid signature is refused with `401`: a ScaleRequest names
machines to delete, so never act on one you can't verify.

## Run it

```sh
openssl rand -hex 32 > scale.secret
cat > scale.sh <<'EOF'
#!/bin/sh
echo "scaling $POOL to $REPLICAS: add $ADD, delete $REMOVE"
EOF
chmod +x scale.sh
python3 examples/scale-webhook/scale_webhook.py --secret-file scale.secret --command ./scale.sh --port 8083
```

Send it a signed request with the helper in `examples/_shared`:

```sh
python3 examples/_shared/webhooks.py --secret-file scale.secret http://127.0.0.1:8083 \
  '{"apiVersion":"basera.dev/v1","kind":"ScaleRequest","pool":"shared","replicas":2,"add":0,"remove":["chunk-7f2c"]}'
```

```text
200
```

The webhook prints:

```text
pool shared: 2 chunks, add 0, remove chunk-7f2c
scaling shared to 2: add 0, delete chunk-7f2c
```

The same request with no signature gets `401 {"error": "the request is not signed"}`.

## Plug it into a cluster

```sh
basera router ... \
  --pool-scale shared=webhook:http://scale-webhook.internal:8083,min=1,max=10,headroom=1 \
  --scale-webhook-secret-file scale.secret
```

Your command gets `POOL`, `REPLICAS`, `ADD` and `REMOVE` (chunk names, space-separated) in its
environment. If it exits non-zero the webhook answers `500`; the router then puts the chunks it
drained back in service and tries again later.

The router waits 10 seconds for the answer. If that runs out it treats the request as failed and
puts the chunks back in service, so a command still running could then delete a chunk that holds
agents again. Keep the command under 10 seconds: for slow work, have it queue the job with your
orchestrator and return. A drain that is never carried out is undone after 5 minutes.

Today's routers sign with `X-Basera-Signature` (an HMAC of the body), which has no timestamp, so a
captured request could be sent again. Serve the webhook over HTTPS on a private network. The
helper also checks the Standard Webhooks headers, which carry a timestamp and are refused after
5 minutes.

## Test it

```sh
python3 examples/scale-webhook/test_example.py
```

## Make it yours

- Make `scale.sh` call your orchestrator: `nomad job scale`, an ECS service update, a cloud VM API.
- To scale on load instead (an HPA or KEDA), skip the webhook and use the router's capacity
  metrics; see [Pool scaling](../../docs/EXTENDING.md#extension-points).
