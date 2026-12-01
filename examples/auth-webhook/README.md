# Auth webhook

A verify webhook tells a Basera cluster who owns a token. When a caller sends a token the router
doesn't know (not a Basera token, not a JWT from a configured issuer), the router asks this
service. The answer names the caller's tenant and whether they are a platform admin.

This example answers from [`tokens.json`](tokens.json). A token is stored either as itself or,
better, as `sha256:<hex>` of the token, so the file never holds a usable secret.

## Run it

```sh
python3 examples/auth-webhook/auth_webhook.py --tokens examples/auth-webhook/tokens.json --port 8081
```

Ask it what the router would:

```sh
curl -s localhost:8081 -d '{"apiVersion":"basera.dev/v1","kind":"TokenReview","request":{"token":"demo-token-alice"}}'
```

```json
{"apiVersion": "basera.dev/v1", "kind": "TokenReview", "response": {"authenticated": true, "tenant": "acme", "name": "alice", "platformAdmin": false, "extra": {"team": "research", "plan": "pro"}}}
```

An unknown token gets `"authenticated": false`, and the router answers the caller `401`.

`extra` is a map of string attributes about the caller, such as a team or a plan. The router keeps
it with the caller, and every audit event of their calls carries it as `data.principal.extra`
(at most 16 entries; keys up to 64 and values up to 256 characters; the rest are dropped). See
[Add your own identity details to audit](../../docs/GUIDE.md#add-your-own-identity-details-to-audit).

## Plug it into a cluster

Add it to the router's plugins file (`--plugins`, or `cluster.plugins` in Helm):

```toml
[[auth.webhook]]
url = "http://auth-webhook.internal:8081"
timeout = "500ms"
fail_mode = "closed"   # if the webhook is down, refuse unknown tokens (503)
cache_ttl = "60s"      # the router reuses an answer this long; at least 1s
```

The router asks only on a cache miss, never on every call. Keep the webhook on a private network:
the request carries the caller's token.

## Test it

```sh
python3 examples/auth-webhook/test_example.py
```

## Make it yours

- Replace `lookup` with a query to your user database or API key service.
- Add a hashed token: `printf %s "$TOKEN" | shasum -a 256`, then put `sha256:<hex>` in the file.
- Put whatever your audit trail needs in `extra`, as string values.
