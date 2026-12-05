"""A dependency-free Basera client, standard library only. It speaks to the daemon's Unix socket,
or to a remote Basera (Kubernetes, another host) when BASERA_URL and BASERA_TOKEN are set.

    python3 basera_client.py            # runs a short demo against agent "py-demo"
"""

import http.client
import json
import os
import socket
import ssl
import urllib.parse

GROUP = "/apis/basera.dev/v1alpha1"


class _UnixConnection(http.client.HTTPConnection):
    def __init__(self, socket_path, timeout=330):
        super().__init__("basera", timeout=timeout)
        self.socket_path = socket_path

    def connect(self):
        self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.sock.settimeout(self.timeout)
        self.sock.connect(self.socket_path)


class BaseraError(Exception):
    def __init__(self, status, body):
        self.status = status
        self.code = body.get("code", "error")
        super().__init__(f"{status} {self.code}: {body.get('message', '')}")


class Basera:
    def __init__(self, socket_path=None, url=None, token=None, ca=None):
        self.url = url or os.environ.get("BASERA_URL")
        self.token = token or os.environ.get("BASERA_TOKEN")
        self.ca = ca or os.environ.get("BASERA_CA")
        self.socket_path = socket_path or os.environ.get("BASERA_SOCKET") or _default_socket()

    def _connect(self):
        if not self.url:
            return _UnixConnection(self.socket_path)
        u = urllib.parse.urlsplit(self.url)
        if u.scheme == "https":
            ctx = ssl.create_default_context(cafile=self.ca)
            return http.client.HTTPSConnection(u.hostname, u.port or 443, timeout=330, context=ctx)
        return http.client.HTTPConnection(u.hostname, u.port or 80, timeout=330)

    def request(self, method, path, body=None):
        conn = self._connect()
        payload = None if body is None else json.dumps(body)
        headers = {"content-type": "application/json"}
        if self.url and self.token:
            headers["authorization"] = f"Bearer {self.token}"
        conn.request(method, path, body=payload, headers=headers)
        resp = conn.getresponse()
        data = resp.read()
        conn.close()
        parsed = json.loads(data) if data else {}
        if resp.status >= 400:
            raise BaseraError(resp.status, parsed)
        return parsed

    # Built-in kinds; a custom kind's plural is the one its ResourceDefinition names.
    PLURALS = {"Agent": "agents", "AgentClass": "agentclasses", "RuntimeClass": "runtimeclasses",
               "Policy": "policies", "Quota": "quotas"}

    def apply(self, obj):
        plural = self.PLURALS[obj["kind"]]
        return self.request("PUT", f"{GROUP}/{plural}/{obj['metadata']['name']}", obj)

    def agent(self, name, cls="default", **spec):
        try:
            return self.request("GET", f"{GROUP}/agents/{name}")
        except BaseraError as e:
            if e.status != 404:
                raise
        body = {"apiVersion": "basera.dev/v1alpha1", "kind": "Agent",
                "metadata": {"name": name}, "spec": {"class": cls, **spec}}
        return self.request("PUT", f"{GROUP}/agents/{name}", body)

    def tool(self, agent, tool, **args):
        return self.request("POST", f"{GROUP}/agents/{agent}/tools/{tool}", args)

    def exec(self, agent, program, *args, **kw):
        return self.tool(agent, "exec", program=program, args=list(args), **kw)

    def events(self, agent):
        return self.request("GET", f"{GROUP}/agents/{agent}/events")["items"]


def _default_socket():
    system = "/run/basera/basera.sock"
    if os.path.exists(system):
        return system
    return os.path.expanduser("~/.basera/run/basera.sock")


if __name__ == "__main__":
    b = Basera()
    b.agent("py-demo")
    b.tool("py-demo", "fs_write", path="main.go",
           content='package main\nimport "fmt"\nfunc main() { fmt.Println("hi from go") }\n')
    print(b.exec("py-demo", "sh", "-c", "go run main.go 2>/dev/null || echo 'go is not installed on this host'")["stdout"], end="")
    print(b.exec("py-demo", "python3", "-c", "print(sum(range(101)))")["stdout"], end="")
    cell = b.tool("py-demo", "interpreter_run", code="import platform\nplatform.system()")
    print(cell["results"][0]["data"]["text/plain"])  # the cell's last expression, 'Linux'
    try:
        b.tool("py-demo", "fs_read", path="../../etc/passwd")
    except BaseraError as e:
        print("refused:", e.code)
    print(len(b.events("py-demo")), "journal entries")
