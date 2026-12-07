# RFC-0002: Tool policies with Cedar, and agentgateway integration

| | |
|---|---|
| Status | Proposed, not built (0.4.4). F6 is superseded by ADR-029 (tokens, `[api] listen`, `admin_token_file`) |
| Builds on | RFC-0001 (core model), ADR-023 (egress gateway) |
| Milestone | M7 |

## Summary

Two integrations that make Basera fit the agent-security stack people already run.

1. **Tool policies in Cedar.** A new `ToolPolicy` kind holds Cedar policies over the 14 tools.
   - The Cedar schema is generated from Basera's own tool catalogue with
     [cedar-for-agents](https://github.com/cedar-policy/cedar-for-agents), so each tool is an
     action whose `context.input` is that tool's typed input.
   - Policies are validated against that schema when applied, and enforced in the daemon before
     every tool call.
   - Example: `forbid (principal, action == Action::"exec", resource) when { context.input.program == "rm" };`
2. **agentgateway.** Basera can sit behind [agentgateway](https://agentgateway.dev), and in front
   of it.
   - **Behind it, as an MCP server.** agentgateway federates Basera's sandboxes with other MCP
     servers, applying its JWT, OAuth and CEL policy.
   - **In front of it, as an egress proxy.** Basera's per-agent gateway forwards to agentgateway
     with the agent's identity, so org-wide egress, credential injection and LLM policy apply per
     agent.
   - **Trusted endpoints** let agents reach a private LLM or MCP gateway that the internal-address
     rule would otherwise refuse.

Neither requires the other, and neither is required to use Basera.

## Problem

Basera's policy today has three dimensions:

| Dimension | Enforced by | Example |
|---|---|---|
| Files | Landlock, three layers | `/workspace` writable, `/etc` read-only |
| Ports | Landlock | TCP 443 only |
| Hosts | Basera's egress gateway | `pypi.org`, `*.github.com` |

What it can't say is anything about the tool calls themselves. Questions like these have no
answer today:
- May this caller use `exec` at all?
- May `exec` run `curl`?
- May `fs_write` touch `*.env`?
- May this agent start background processes after 18:00?

Teams already write such rules in Cedar (AWS Verified Permissions, the cedar-for-agents MCP
tooling) or as CEL in their gateway (agentgateway's `mcpAuthorization`).

Separately, organisations that run agentgateway want every agent's MCP and LLM traffic to cross
it. Basera can't serve MCP to a remote gateway today: MCP is stdio-only. (When this was written
the API was a local socket too; the TCP API with tokens has since landed, ADR-029.) Basera's egress also can't chain to a corporate proxy, and its internal-address rule
blocks a private LLM gateway.

## Goals and non-goals

**Goals.**
- Typed, validated, per-tool policy that fails closed.
- Basera usable as an agentgateway MCP target, locally (stdio) and remotely (streamable HTTP).
- Agent traffic chained through agentgateway, carrying the agent's identity.
- Agents able to reach private gateway endpoints that the host owner trusts.

**Non-goals.**
- Replacing Landlock or the egress gateway with Cedar. Cedar decides tool calls; the kernel
  still enforces files and ports.
- Running agentgateway for the user. Basera documents and tests the configuration, and doesn't
  bundle it.
- Multi-tenant authentication of remote callers beyond a bearer token (bearer tokens landed in
  M7, ADR-029).

## Requirements

| ID | Functional requirement |
|---|---|
| F1 | `ToolPolicy` objects hold Cedar policy text. Applying one validates it against the generated schema and refuses it with Cedar's diagnostics if invalid. |
| F2 | Before any tool runs, the daemon evaluates all `ToolPolicy` objects of the agent's tenant (plus platform ones). A `forbid`, or the absence of a `permit` when a tenant opts into default-deny, refuses the call with `403 policy_denied`, naming the policy id. |
| F3 | Cedar sees: principal `Basera::Caller` (name, tenant, platform admin); action, the tool name; resource `Basera::Agent` (name, tenant, class, labels); `context.input` (the tool's input, typed); `context.session` (time, transport: `socket`, `http` or `mcp`). |
| F4 | `basera policy schema` prints the generated Cedar schema; `basera policy check FILE` validates a policy file offline. |
| F5 | The daemon serves MCP over streamable HTTP at `/mcp/agents/{name}`, on its socket and on an optional TCP listener. |
| F6 | The TCP listener requires `Authorization: Bearer` with a token from a file (constant-time compare), and is off by default. *Superseded by ADR-029: tokens come from the token store (`basera token create`), with `[api] admin_token_file` for bootstrap.* |
| F7 | `[egress] upstream = "http://…"` forwards every allowed agent connection through an upstream proxy with CONNECT, adding `X-Basera-Tenant`, `X-Basera-Agent` and `X-Basera-Agent-Uid` headers, plus Proxy-Authorization from the URL's credentials. |
| F8 | `[egress] trusted = ["host:port", …]` names endpoints every agent may reach, exempt from the allowlist and the internal-address rule. It's set in daemon configuration only. |

| ID | Non-functional requirement |
|---|---|
| N1 | Cedar evaluation adds at most 50 µs p99 per tool call with 100 policies (estimate: Cedar's published evaluation is µs-scale; to be measured by `basera bench`). |
| N2 | A policy that fails to evaluate denies the call (fail closed), and is journalled as `policy_error`. |
| N3 | The MCP-over-HTTP endpoint answers within 1 ms of the same tool's REST endpoint at p50. |
| N4 | Without `upstream` or `trusted`, egress behaviour is unchanged (ADR-023). |

## Proposal

```mermaid
flowchart LR
    subgraph callers["Callers"]
        AG["agentgateway<br/>JWT · CEL · federation"]:::star
        CC["MCP client<br/>stdio"]:::cp
        APP["HTTP client"]:::cp
    end
    subgraph basera["baserad"]
        MCPH["/mcp/agents/NAME<br/>streamable HTTP"]:::cp
        REST["/apis/.../tools/TOOL"]:::cp
        CED{"Cedar<br/>ToolPolicy"}:::cp
        TOOLS["tools"]:::cp
        EG["egress gateway<br/>allowlist · internal check"]:::cp
    end
    SB["agent sandbox"]:::dp
    UP["agentgateway egress<br/>route mode · basicAuth"]:::star
    LLM(("LLMs · MCP servers · internet")):::star

    AG -->|"Bearer token over TCP"| MCPH
    CC -->|"basera mcp"| REST
    APP --> REST
    MCPH --> CED
    REST --> CED
    CED -->|"permit"| TOOLS
    TOOLS --> SB
    SB -->|"HTTPS_PROXY"| EG
    EG -->|"CONNECT + X-Basera-Agent"| UP
    UP --> LLM

    classDef cp fill:#e7e6fb,stroke:#6b6be0,color:#20233a
    classDef dp fill:#cdeee7,stroke:#12a594,color:#10302b
    classDef star fill:#ffe6a7,stroke:#d99a1c,stroke-width:2px,color:#3a2c07
    classDef store fill:#e6e9ef,stroke:#5b6472,color:#20233a
```

### Tool policies

```yaml
apiVersion: basera.dev/v1alpha1
kind: ToolPolicy
metadata: {name: no-destructive-shell}
spec:
  cedar: |
    @id("no-rm")
    forbid (principal, action == Basera::Action::"exec", resource)
    when { context.input.program == "rm" || context.input.program == "dd" };

    @id("analysts-read-only")
    forbid (principal, action in [Basera::Action::"fs_write", Basera::Action::"fs_remove", Basera::Action::"fs_move"], resource)
    when { resource.labels.contains("team=analysts") };
```

- **Schema.** `cedar-policy-mcp-schema-generator` (0.8, Apache-2.0) takes the MCP tool descriptions,
  which `basera_api::tools::catalog()` already produces in that shape, plus a stub declaring
  `@mcp_principal("Caller")`, `@mcp_resource("Agent")` and `@mcp_context("session")`. Generated
  once at startup.
- **Requests.** Built with the same crate's `RequestGenerator`, which maps the tool input into
  `context.input` to match the schema. Evaluated with `cedar-policy` 4.15.
- **Policy set.** Platform `ToolPolicy` objects plus the tenant's, compiled into one `PolicySet`
  and cached. The store's broadcast invalidates the cache on change.
- **Default.** If no policy mentions a tool, it's allowed: today's behaviour. A tenant opts into
  default-deny with `spec.default: deny` on any of its policies.
- **Errors.** Denials are journalled as `policy_denied`, with `{"layer": "cedar", "policy": "no-rm"}`.

**Where it sits.** Cedar runs before the tool and before the sandbox. A `permit` grants nothing
the kernel layers don't already allow, so Cedar can only narrow, consistent with RFC-0001's layering.

### agentgateway, inbound (Basera as an MCP server)

**Local** (agentgateway on the same host) works today with no change:

```yaml
mcp:
  targets:
  - name: sandbox
    stdio: {cmd: basera, args: [mcp, --agent, team-sandbox]}
```

**Remote** (agentgateway in a cluster, Basera on a node) needs F5 and F6:

```toml
# basera.toml
[api]
listen = "0.0.0.0:7878"
admin_token_file = "/etc/basera/token"   # as built (ADR-029); or issue one with basera token create
```

```yaml
# agentgateway
mcp:
  targets:
  - name: sandbox
    mcp: {host: http://basera-node:7878/mcp/agents/team-sandbox}
    policies:
      backendAuth: {key: "$BASERA_TOKEN"}
  policies:
    mcpAuthorization:
      rules:
      - 'mcp.tool.name != "sandbox_exec" || jwt.groups.exists(g, g == "engineers")'
```

The MCP handler moves from the CLI into `basera-server`, so stdio and HTTP share one
implementation. Streamable HTTP allows plain JSON responses to POSTs, which is enough because every
Basera tool returns one result. A GET returns `405`, since the server opens no stream.

### agentgateway, outbound (agentgateway as Basera's egress)

```toml
[egress]
upstream = "http://basera:secret@agentgateway.internal:3000"
trusted = ["agentgateway.internal:3001"]   # its LLM endpoint, reachable by every agent
```

```yaml
# agentgateway: route mode, so the CONNECT request carries HTTP policy and headers
frontendPolicies: {connect: {mode: route}}
binds:
- port: 3000
  listeners:
  - protocol: HTTP
    policies:
      basicAuth: {htpasswd: {file: htpasswd.txt}, mode: strict, authorizationLocation: {header: {name: proxy-authorization, prefix: "Basic "}}}
    routes:
    - hostnames: [pypi.org, files.pythonhosted.org, api.github.com]
      backends: [{dynamic: {}}]
```

- **Basera still applies its own allowlist and internal-address check first**, as defence in
  depth.
- **agentgateway can add rules per agent,** because `request.headers["x-basera-agent"]` is visible
  in route mode.
- **Without the headers, the per-agent dimension is lost.** In Istio ambient, all of an agent
  pod's traffic shares the pod's identity, so agentgateway, as a waypoint, sees one workload.
  Chaining with the headers restores per-agent attribution.

## Alternatives considered

| Alternative | Why not |
|---|---|
| OPA/Rego for tool policy (RFC-0001 plans OPA for tenancy) | Rego isn't typed against tool inputs, and there is no generator from MCP schemas. Cedar has both, plus analysis tooling for agents. OPA stays the plan for coarse tenancy authorization in M7. |
| CEL in Basera, matching agentgateway | Untyped at authoring time, so a misspelt input field silently never matches. Users who want CEL already have it in agentgateway, one hop earlier. |
| Policy only at the gateway | It only covers traffic that crosses the gateway. Local MCP clients, the CLI and HTTP callers on the socket would bypass it. |
| A sidecar agentgateway per agent | Adds a process per agent (~10 MB each, estimated from a typical Rust proxy's RSS) against ~250 KiB per agent today. Chaining one shared upstream gives the same policy point. |

## Compatibility

- **Purely additive.** New kind, new optional config sections, new endpoint.
- **No `ToolPolicy` objects means today's behaviour.** Without `[egress] upstream` and `trusted`,
  egress is byte-for-byte today's.
- **The TCP listener is off by default.** Turning it on is an explicit operator decision with a
  token.

## Risks and open questions

1. **Dependency size.** `cedar-policy` adds about 2 MB to the binary (estimate). Accept, or put it
   behind a default-on feature?
2. **Schema stability.** Tool input types are the Cedar context types, so a new optional tool field
   is compatible, but a removed one breaks existing policies. That's already true of the MCP
   schema; Basera never removes fields.
3. **Generator version pin.** `cedar-policy-mcp-schema-generator` pins `cedar-policy-core =4.15.0`,
   so Basera must move with it.
4. **Bearer-token-only remote access** is a stopgap until M7's authentication. Should the listener
   also accept mTLS?
