# Event receiver

A Basera cluster sends every agent lifecycle change (created, starting, running, paused,
suspended, failed, moved, deleted) to the webhooks you configure. Use them to bill by the minute,
update a dashboard, or start work when an agent comes up.

Events arrive in order and at least once: after a network error the router sends a batch again,
so a receiver drops events it has already seen by `id`. This example checks the signature
([Standard Webhooks](https://www.standardwebhooks.com)), drops duplicates, prints each new event,
and appends it to a file as one JSON line.

Each event is a [CloudEvent](https://cloudevents.io) 1.0; a batch is a JSON array of them, sent as
`application/cloudevents-batch+json`:

```json
{"specversion": "1.0", "id": "42", "source": "basera://basera/acme/researcher",
 "type": "dev.basera.agent.running", "subject": "researcher", "time": "2026-12-01T10:00:01.000000Z",
 "datacontenttype": "application/json",
 "data": {"id": 42, "at": "2026-12-01T10:00:01Z", "tenant": "acme", "name": "researcher", "uid": "9b1d",
          "epoch": 1, "kind": "running", "phase": "Running", "chunk": "chunk-7f2c", "pool": "shared", "reason": null}}
```

## Run it

```sh
openssl rand -hex 32 > events.secret
python3 examples/event-receiver/event_receiver.py --secret-file events.secret --out events.ndjson --port 8084
```

Send it a signed batch with the helper in `examples/_shared`, then the same last event again:

```sh
python3 examples/_shared/webhooks.py --secret-file events.secret http://127.0.0.1:8084 \
  '[{"specversion":"1.0","id":"41","source":"basera://basera/acme/researcher","type":"dev.basera.agent.created","subject":"researcher","data":{"id":41,"tenant":"acme","name":"researcher","kind":"created","phase":"Starting","chunk":"chunk-7f2c"}},{"specversion":"1.0","id":"42","source":"basera://basera/acme/researcher","type":"dev.basera.agent.running","subject":"researcher","data":{"id":42,"tenant":"acme","name":"researcher","kind":"running","phase":"Running","chunk":"chunk-7f2c"}}]'
python3 examples/_shared/webhooks.py --secret-file events.secret http://127.0.0.1:8084 \
  '[{"specversion":"1.0","id":"42","source":"basera://basera/acme/researcher","type":"dev.basera.agent.running","subject":"researcher","data":{"id":42,"tenant":"acme","name":"researcher","kind":"running","phase":"Running","chunk":"chunk-7f2c"}}]'
```

```text
200 {"received": 2}
200 {"received": 0}
```

The receiver prints each event once:

```text
41 acme/researcher created phase=Starting chunk=chunk-7f2c
42 acme/researcher running phase=Running chunk=chunk-7f2c
```

## Plug it into a cluster

```sh
basera router ... \
  --event-webhook billing=http://event-receiver.internal:8084 \
  --event-webhook-secret-file events.secret
```

In Helm, set `cluster.events.webhooks` and `cluster.events.secretName`. The name (`billing`) keeps
the webhook's place in the event log, so keep it stable. A webhook that is down delays only
itself; the router resumes from where it stopped.

Prefer to pull? Tenants can read their own events with
`GET /cluster/v1/events?after=<id>&watch=true`, a stream of JSON lines, with no webhook at all.

## Test it

```sh
python3 examples/event-receiver/test_example.py
```

## Make it yours

- Replace `handle_event` to write to your database or queue.
- Keep the last `id` you handled somewhere durable if a restart must not repeat side effects; the
  in-memory list of seen ids is lost when the receiver restarts.
