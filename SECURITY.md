# Security policy

Basera is a sandbox, so isolation bugs are the most important bugs we can get.

## Reporting a vulnerability

Please **do not** open a public issue. Report it privately through GitHub's
[security advisories](https://github.com/mayur-tolexo/basera/security/advisories/new). Include the
host details from `basera doctor --json`, the runtime class, and the smallest reproduction you have.

We will acknowledge the report within 3 working days and keep you updated until it is fixed.

## In scope

- Escaping a sandbox, or reading or writing outside an agent's granted paths or ports.
- Reaching another tenant's agents, files, snapshots or journal.
- Reaching the daemon's socket, state directory or cloud metadata endpoints from inside a sandbox.
- Bypassing authentication, authorization or quotas.

## Known limits (not vulnerabilities)

- The **Light** tier shares the host kernel. It is access control for a single trusted owner, not a
  boundary between tenants, and Basera refuses to use it for more than one tenant.
- Snapshots are encrypted only with `[snapshots] secret_key_file` set; without it, whoever can
  read the snapshot store reads agents' files and, on gVisor, their memory. Workspaces and
  checkpoints on a node's own disk are never encrypted by Basera (use disk encryption, see
  [RFC-0008](docs/rfcs/0008-encrypted-snapshots.md)).
- Phase 1 is early software and has not been audited. Don't rely on it for hostile multi-tenant
  workloads yet.
