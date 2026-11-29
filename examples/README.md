# Examples

Each example runs against a daemon started with `basera up` and uses only standard libraries.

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

[docs/EXTENDING.md](../docs/EXTENDING.md) explains the patterns behind them.
