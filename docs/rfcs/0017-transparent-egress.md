# RFC-0017: Transparent egress

| | |
|---|---|
| Status | Built for 0.10.0 (ADR-083); routes in 0.12.0 (ADR-093) |
| Builds on | ADR-023 (egress through a per-agent gateway), RFC-0004 (cluster mode) |

## Summary

A gVisor agent has no network: `runsc --network=none`, and its only way out is an HTTP proxy
relay to its gateway. Clients that use `HTTP(S)_PROXY` get out; `psql`, `mysql`, `ssh`,
`git@host:`, mail, and anything over UDP do not, even when the policy allows them. This RFC gives
each agent a private network whose only peer is its own gateway: the host kernel redirects every
TCP connection and UDP datagram the agent sends to that gateway, which applies the same grants
as today, answers the agent's DNS, and connects out. Every protocol works; nothing goes around
the gateway.

## Problem

| Client | Proxy mode today |
|---|---|
| curl, pip, npm, git over HTTPS, most SDKs | Works (`HTTPS_PROXY`) |
| `psql`, `mysql`, `redis-cli`, `mongosh` | Fails: no proxy support, no route |
| `ssh`, `git@github.com:` | Fails |
| DNS from the agent, any UDP | Fails |

An agent allowed `db.example.com:5432` can't use it.

## Goals

| # | Goal |
|---|---|
| G1 | Any TCP or UDP client in an agent reaches what its grants allow, with no configuration |
| G2 | Grants, the internal-address refusal, the journal and live policy changes behave as today |
| G3 | Host rules work for every protocol: a name the agent resolved through its gateway is the name its connection is checked against |
| G4 | Nothing the agent sends leaves except through its gateway; agents can't reach each other or the chunk |
| G5 | Suspend, restore and moving to another chunk keep working |
| G6 | Opt-in per AgentClass (`egress.mode: transparent`), proxy mode unchanged |

Non-goals: ingress, bandwidth limits, ICMP other than echo, IPv6 inside the agent.

## Design

```mermaid
flowchart LR
    A["agent<br/>any socket"] -->|"veth"| K{"host kernel<br/>per-agent rules"}
    K -->|"TCP: TPROXY"| T["agent's gateway<br/>TCP port"]
    K -->|"UDP: TPROXY"| U["agent's gateway<br/>UDP port"]
    T --> D{"grants<br/>internal refusal"}
    U --> D
    U -->|"DNS to gateway"| R["resolver<br/>name map"]
    R --> D
    D -->|"allowed"| O(("upstream"))
    D -->|"denied"| X["reset / drop<br/>journal"]
```

### Network per agent

On start and restore, before `runsc`:

1. A network namespace and a veth pair; the agent's end moves into the namespace.
2. Every agent has the same address, `10.64.0.2`, so a fork or a restore on another chunk finds
   the one its checkpoint holds. Nothing on a link is connection-tracked, since two agents'
   flows could share a tuple. The chunk tells links apart by mark: a link's packets carry one
   made from its gateway's TCP port, its gateway's sockets carry the same, and a rule sends that
   mark to a table that routes the address out on that veth.
3. Agent side: `10.64.0.2/32`, a default route through `10.64.0.1` on-link, loopback up. Chunk
   side: `10.64.0.1/32` on the veth (the same local address on every veth).
4. Rules on the chunk's end of the veth: TCP and UDP are TPROXY'd to the agent's gateway ports
   and marked, marked traffic is accepted, everything else from the veth is dropped, and nothing
   from it is forwarded.
5. `runsc --network=sandbox` in that namespace. gVisor takes the interface: it reads the address
   and routes and removes them from the namespace, so a namespace is never reused; restore makes
   a fresh one.

On suspend, stop and delete the rules, veth and namespace go.

### Gateway

The agent's gateway already exists per agent, with its grants and journal. It gains:

- **A TCP listener** on its port: TPROXY keeps the original destination as the connection's
  local address.
- **A UDP socket** with `IP_TRANSPARENT`: the original destination from `IP_RECVORIGDSTADDR`;
  replies leave from that address so the agent accepts them.
- **A resolver** for UDP to `10.64.0.1:53`: a name outside the grants answers `NXDOMAIN`; a granted
  name is resolved upstream, internal answers are refused, and each answer is kept in the
  agent's name map (address → name, for the record's TTL). The map is saved in the agent's
  checkpoints, so a restored agent or a fork, on any chunk, still has names for addresses it
  resolved before.
- **Naming a connection**: the name map first; then a TLS ClientHello's SNI or an HTTP `Host`,
  read without consuming them; else the bare address, which only a host-less grant matches. The
  agent chose both the name it sends and the address it dialled, so a name from SNI or `Host`
  counts only when the gateway's own lookup of it returns that address: an agent can't name an
  allowed host and dial another.

Then, as in proxy mode: the grants decide, internal addresses are refused, the gateway connects to
the address it checked and copies bytes both ways, and the journal records `net_allowed` or
`net_denied` with bytes counted.

A denied TCP connection is accepted by the kernel and then reset by the gateway; a client sees
the reset, not a refused SYN.

### Extension points

The decision and the destination are the seams the gateway grows by, so a deployment can add
policy without forking:

| Seam | Default | Plugin |
|---|---|---|
| Decide | grants + internal refusal | a webhook that may only deny; cached; fails closed |
| Route | connect directly | an upstream HTTP proxy, or an L7 gateway (such as agentgateway) for matching names |
| Observe | journal + metrics | a flow sink |

Routes to an upstream proxy are built (ADR-093); decide and observe plugins are not yet.

## Invariants

1. An agent's only peer is its veth, and everything from it reaches only its gateway.
2. Every new flow is decided by the gateway, outside the agent.
3. Internal addresses are refused whatever grants, plugins or routes say.
4. A plugin or route narrows or redirects allowed traffic, never allows more.
5. A policy change applies to the next flow.
6. Every decision is journalled.

## Measured

A spike on a Kubernetes node, with this release's runsc and a stand-in gateway:

| What | Result |
|---|---|
| `psql`, `ssh`, git over HTTPS, `dig` to an outside resolver, all without proxy settings | Work |
| Throughput through the redirect and a Python stand-in gateway | 3.7 Gbit/s |
| Namespace + veth | 28-47 ms (made ahead of time for warm agents) |
| `runsc run --network=sandbox` | 73 ms |

## Compatibility

- Proxy mode stays the default and unchanged; in transparent mode the proxy variables stay set, so
  clients that use them go through the same gateway.
- Grants, the API and the journal's events are unchanged.
- A chunk needs `CAP_NET_ADMIN` and the `xt_TPROXY` and `xt_CT` modules; without them a
  transparent class is refused with a message, not run without egress.

## Testing

- Unit: link marks, name map, naming a connection, the rules a veth gets.
- Gateway: a TCP and a UDP flow through a fake redirect; deny; internal refusal; resolver.
- gVisor CI: `psql` to a test Postgres, `ssh` to a test sshd, DNS, git over HTTPS without proxy
  variables, a denied port, an internal address, another agent unreachable, and a suspend and
  restore with an open connection closed and a new one working.

