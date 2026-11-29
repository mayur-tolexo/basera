# Examples

Each example runs against a daemon started with `basera up` and uses only standard libraries. The
Python and Node clients also reach a remote Basera when `BASERA_URL` and `BASERA_TOKEN` are set
(and `BASERA_CA` for a private certificate), the same variables the CLI reads.

| Example | Shows |
|---|---|
| [python/basera_client.py](python/basera_client.py) | A complete Python client: agents, tools, typed errors and the journal. `python3 basera_client.py` runs a demo. |
| [node/basera-client.mjs](node/basera-client.mjs) | The same from Node 18+, including a background process |
| [manifests/data-agent.yaml](manifests/data-agent.yaml) | A tenant `Policy`, an `AgentClass` that narrows it, and an `Agent` of that class |
| [controller/](controller) | A custom `Notebook` kind and a ~60-line controller that runs each notebook in its own sandbox and reports to `/status` |

```sh
basera up &
python3 examples/python/basera_client.py
node examples/node/basera-client.mjs
basera apply -f examples/manifests/data-agent.yaml && basera exec analyst -- python3 -V
basera apply -f examples/controller/notebook.yaml
python3 examples/controller/notebook_controller.py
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

[docs/EXTENDING.md](../docs/EXTENDING.md) explains the patterns behind them.
