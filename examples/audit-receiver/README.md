# Audit receiver

Basera's audit trail is the record of who did what to every agent: each tool call and result,
file write, process, network decision and phase change, with the caller and the details their
sign-in carried. A daemon (`[audit] sinks`) or a cluster's routers (`--event-webhook-audit`) send
it to a webhook; this example is that webhook.

It checks the [Standard Webhooks](https://www.standardwebhooks.com) signature, drops events it
has already seen by their CloudEvents `id` (deliveries are at least once), adds fields of its own,
prints a line per event, appends it to a JSON-lines file, and can forward it to another URL.
Standard library only.

## Run it

```sh
printf 'whsec_%s' "$(openssl rand -base64 32)" > audit.secret
python3 examples/audit-receiver/audit_receiver.py --secret-file audit.secret --out received.jsonl --port 8085
```

Point a daemon at it in its configuration:

```toml
[[audit.sinks]]
kind = "webhook"
url = "http://127.0.0.1:8085"
secret_file = "/path/to/audit.secret"
```

Every journal entry then prints a line, for example when an admin acting for `user:alice` creates
an agent:

```text
2026-12-01T07:11:59.102780Z me/researcher applied  by user:alice (user)
```

and `received.jsonl` holds the CloudEvent with this receiver's fields added:

```json
{"specversion": "1.0", "id": "01a23072-2e7e-702a-8204-01dda0e0de3d:1",
 "source": "basera://laptop/me/researcher", "type": "dev.basera.agent.applied",
 "subject": "researcher", "time": "2026-12-01T07:11:59.102780Z", "datacontenttype": "application/json",
 "data": {"agent": "researcher", "uid": "01a23072-2e7e-702a-8204-01dda0e0de3d", "tenant": "me", "seq": 1,
          "principal": {"id": "user:alice", "kind": "user", "extra": {"team": "red"}}, "detail": {...}},
 "received_at": "2026-12-01T07:11:59.214519+00:00", "team": "red"}
```

On a cluster, give the routers the same secret:

```sh
basera router ... --event-webhook audit=http://audit-receiver.internal:8085 \
  --event-webhook-secret-file audit.secret --event-webhook-audit
```

That webhook also receives lifecycle events (`dev.basera.agent.running` and the rest); this
receiver stores them too.

## Test it

```sh
python3 examples/audit-receiver/test_example.py
```

## Make it yours

- Change `enrich` to add your own fields: a request id from your gateway, a customer id looked up
  from the tenant, a detail an authenticator added (`data.principal.extra`). See [Add your own
  identity details to audit](../../docs/GUIDE.md#add-your-own-identity-details-to-audit) for how
  those details get there.
- Replace `handle_event` to write to your SIEM, a database or a queue.
- Keep the ids you have handled somewhere durable if a restart must not repeat side effects: the
  in-memory set is lost when the receiver restarts.
