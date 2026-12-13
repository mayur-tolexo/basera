# Examples

The client and controller examples run against a daemon started with `basera up`; every example
uses only standard libraries. The Python and Node clients also reach a remote Basera when `BASERA_URL` and `BASERA_TOKEN` are set
(and `BASERA_CA` for a private certificate), the same variables the CLI reads.

| Example | Shows |
|---|---|
| [python/basera_client.py](python/basera_client.py) | A complete Python client: agents, tools, typed errors and the journal. `python3 basera_client.py` runs a demo. |
| [node/basera-client.mjs](node/basera-client.mjs) | The same from Node 18+, including a background process |
| [manifests/data-agent.yaml](manifests/data-agent.yaml) | A tenant `Policy`, an `AgentClass` that narrows it, and an `Agent` of that class |
| [terminal/attach.py](terminal/attach.py) | A terminal in an agent over the `attach` WebSocket, with the WebSocket framing written out ([GUIDE.md](../docs/GUIDE.md)) |
| [protocol-adapter/](protocol-adapter) | A platform's own sandbox REST API served by mapping it onto Basera's tools, exec stream and ranged raw files |
| [controller/](controller) | A custom `Notebook` kind and a ~60-line controller that runs each notebook in its own sandbox and reports to `/status` |
| [auth-webhook/](auth-webhook) | A verify webhook: tells a cluster which tenant owns a token, from a file of known tokens |
| [admission-webhook/](admission-webhook) | An admission webhook: holds each tenant to a per-agent size and a list of classes |
| [scale-webhook/](scale-webhook) | A scale webhook: verifies a `ScaleRequest` and runs your command to add or remove chunks |
| [event-receiver/](event-receiver) | A lifecycle event receiver: verifies, drops duplicates, prints and stores each event |
| [audit-receiver/](audit-receiver) | An audit trail receiver: verifies, drops duplicates, adds your own fields, stores and forwards |
| [custom-runtime/](custom-runtime) | A skeleton sandbox driver (the `Isolator` trait), built and tested with the workspace |
| [custom-accelerator/](custom-accelerator) | A skeleton accelerator driver (the `Accelerator` trait) for any CDI-described device class, built and tested with the workspace |

```sh
basera up &
python3 examples/python/basera_client.py
node examples/node/basera-client.mjs
basera apply -f examples/manifests/data-agent.yaml && basera exec analyst -- python3 -V
basera apply -f examples/controller/notebook.yaml
python3 examples/controller/notebook_controller.py
python3 examples/terminal/attach.py demo
ADAPTER_KEY=secret python3 examples/protocol-adapter/adapter.py
```

Against Basera on Kubernetes, install the [Helm chart](../deploy/helm/basera) and reach its
Service (see [INSTALL.md](../docs/INSTALL.md#kubernetes)):

```sh
kubectl port-forward svc/basera 7878 &
export BASERA_URL=http://localhost:7878
export BASERA_TOKEN=$(kubectl get secret basera-admin -o jsonpath='{.data.token}' | base64 -d)
python3 examples/python/basera_client.py
node examples/node/basera-client.mjs
```

The webhook examples need no daemon: each starts on a local port, and its `test_example.py`
sends it the requests a router would.

```sh
for t in examples/*/test_*.py; do python3 "$t"; done
```

[docs/EXTENDING.md](../docs/EXTENDING.md#extension-points) lists every extension point and the
example for each.
