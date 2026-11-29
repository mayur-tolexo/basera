// A dependency-free Basera client for Node 18+: the daemon's API over its Unix socket.
//
//   node basera-client.mjs        # runs a short demo against agent "node-demo"

import http from "node:http";
import os from "node:os";
import fs from "node:fs";

const GROUP = "/apis/basera.dev/v1alpha1";
const socketPath =
  process.env.BASERA_SOCKET ??
  (fs.existsSync("/run/basera/basera.sock")
    ? "/run/basera/basera.sock"
    : `${os.homedir()}/.basera/run/basera.sock`);

function request(method, path, body) {
  return new Promise((resolve, reject) => {
    const req = http.request(
      { socketPath, path, method, headers: { "content-type": "application/json" } },
      (res) => {
        let data = "";
        res.on("data", (c) => (data += c));
        res.on("end", () => {
          const parsed = data ? JSON.parse(data) : {};
          if (res.statusCode >= 400) {
            reject(Object.assign(new Error(`${res.statusCode} ${parsed.code}: ${parsed.message}`), parsed));
          } else {
            resolve(parsed);
          }
        });
      },
    );
    req.on("error", reject);
    if (body !== undefined) req.write(JSON.stringify(body));
    req.end();
  });
}

const tool = (agent, name, args = {}) => request("POST", `${GROUP}/agents/${agent}/tools/${name}`, args);

await request("PUT", `${GROUP}/agents/node-demo`, {
  apiVersion: "basera.dev/v1alpha1",
  kind: "Agent",
  metadata: { name: "node-demo" },
  spec: { class: "default" },
});
const out = await tool("node-demo", "exec", { program: "sh", args: ["-c", "echo $((6 * 7)) from $(hostname)"] });
console.log(out.stdout.trim(), "exit", out.exit_code);
const proc = await tool("node-demo", "process_start", { program: "sleep", args: ["60"] });
console.log("started", proc.process_id);
console.log("killed:", (await tool("node-demo", "process_kill", { process_id: proc.process_id })).signalled);
