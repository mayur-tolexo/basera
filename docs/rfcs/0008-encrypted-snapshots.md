# RFC-0008: Encrypted snapshots

| | |
|---|---|
| Status | Implemented in 0.4.0 (ADR-055). Since then: the Helm values are `cluster.snapshots.keySecretName`, `previousKeys` and `requireEncryption`, the key is mounted on chunks only, and every pool a tenant can reach should share one key, since a fork may land in any of them (F6 and the Keys table) |
| Builds on | ADR-038 (snapshots in object storage), ADR-039 (pools), ADR-044 (snapshots, sealed env), ADR-049 (named snapshots) |

## Summary

Every snapshot Basera writes to a snapshot store is encrypted before it leaves the node:
suspend snapshots, named snapshots and cluster uploads alike, and with them the workspace, a
root agent's layer and, on gVisor, the memory checkpoint. Each snapshot gets its own random data
key; the data key is wrapped by the key in `[snapshots] secret_key_file`, which already seals
env values in records. Reading checks a tag on every 64 KiB, so a changed, truncated or moved
snapshot is refused rather than restored.

## Problem

| Today | Effect |
|---|---|
| Snapshot tars are stored in the clear | Whoever can read the bucket (or a backup of it, or a leaked presigned URL) reads every tenant's files |
| A gVisor memory checkpoint is in them | Memory holds what files don't: env values, tokens, keys an agent fetched, decrypted data |
| Only env values in the record are sealed, and only where a key is set | The chart sets no key, so in cluster mode env values are left out of records and lost on restore |

## Goals and non-goals

1. **F1.** With a key configured, every snapshot put to the store is encrypted, and nothing of its
   plaintext is written to the store or to the node beyond what packing already writes.
2. **F2.** A snapshot restores only under a key it was written for, only as the agent it was
   written for (tenant, uid and name are authenticated), and only whole: any changed, reordered
   or missing byte fails the restore with `bad_snapshot`, before anything is unpacked.
3. **F3.** Keys rotate: a new current key encrypts from then on, and `previous_key_files` still
   decrypt older snapshots.
4. **F4.** Snapshots written before this, in the clear, still restore unless
   `require_encryption = true`.
5. **F5.** The record at the front of a snapshot can be read without decrypting the rest, so
   `basera snapshots restore` stays a cheap listing.
6. **F6.** In cluster mode each pool's chunks get the key of that pool only: a dedicated pool's
   snapshots are unreadable to other pools' chunks.

Non-goals: encrypting files on the node while the agent lives (workspaces, checkpoints runsc
writes, root layers: that is the node's disk encryption), a KMS integration (the format leaves
room for one, see Alternatives), and encrypting the journal.

## Proposal

```mermaid
flowchart LR
    P["pack<br/>record, workspace,<br/>checkpoint, layer"]:::dp -->|"tar stream"| E["encrypt<br/>64 KiB segments"]:::dp
    K[("secret_key_file<br/>per pool")]:::store -->|"wraps a fresh<br/>data key"| E
    E -->|"one file"| S[("snapshot store<br/>dir or S3")]:::star
    S -->|"get"| D["decrypt and verify<br/>then unpack"]:::dp

    classDef dp fill:#cdeee7,stroke:#12a594,color:#10302b
    classDef star fill:#ffe6a7,stroke:#d99a1c,stroke-width:2px,color:#3a2c07
    classDef store fill:#e6e9ef,stroke:#5b6472,color:#20233a
```

### Format

```
"BSN1"                 magic and version
key id                 8 bytes: the first 8 of SHA-256 of the wrapping key, which is
                       HKDF-SHA256 of the key file ("basera snapshot wrap v1")
wrapped data key       AES-256-GCM of a random 32-byte data key under the wrapping key,
                       AAD = the agent's `<tenant>/<uid>` (its cluster uid on a chunk)
nonce prefix           7 random bytes
segments               each 64 KiB of tar (the last one shorter), AES-256-GCM under the data
                       key, nonce = prefix | 4-byte counter | 1 byte "last", 16-byte tag
```

This is the STREAM construction: the counter stops reordering, the last flag stops truncation,
and binding the wrapped key to the agent stops a snapshot being restored as another agent. A
fork opens its source's snapshot as the source. AES-256-GCM is what `ring` already provides in the tree and what env sealing uses.

### Pipeline

- **Write.** `pack` writes its tar through the encrypting writer into the one file it writes
  today, so encryption costs no extra copy on disk. `put` uploads that file, as now.
- **Read.** `get` downloads the file; decryption streams it into the tar that `unpack` reads,
  verifying each segment. A failed tag stops before `unpack` has touched the agent's files.
- **Records.** The record is the tar's first entry, so a reader decrypts segments until it has
  the record and stops: a record is a few KiB, the first segment.

### Keys

| Setting | Meaning |
|---|---|
| `[snapshots] secret_key_file` | The current key (32 bytes, raw or base64), as today. With it, snapshots are encrypted and env values sealed |
| `[snapshots] previous_key_files` | Keys that only decrypt, for rotation |
| `[snapshots] require_encryption` | Refuse to restore a snapshot in the clear |
| Helm `snapshots.keySecretName` | A Secret with key `key` (and `previous-*`), mounted on daemons and chunks; each pool's release names its own |

A missing key leaves behaviour as today, with a warning at start in cluster mode.

## Requirements

| # | Non-functional requirement |
|---|---|
| N1 | Encryption and decryption run at 1 GB/s or more per core where the CPU has AES instructions (estimated from AES-GCM's usual speed; the implementation measures it), so a 4 GiB checkpoint adds about 4 s of CPU, overlapping the upload |
| N2 | Size overhead is 16 bytes per 64 KiB (0.02%) plus a 64-byte header (calculated) |
| N3 | A wrong key, another agent's path or a flipped byte fails with a message naming which, never a partial restore |
| N4 | Without a key configured, nothing changes |

## Alternatives considered

| Option | For | Against | Verdict |
|---|---|---|---|
| **Envelope: data key per snapshot, wrapped by a key file** (this RFC) | No new dependency; rotation is a new key id; a KMS can wrap data keys later | Chunks hold their pool's key | Chosen |
| Object store server-side encryption | Nothing to build | Doesn't protect against bucket readers, leaked presigned URLs, or a local store directory | Rejected as the only protection; still worth enabling |
| A KMS (Vault, cloud KMS) wraps each data key | Keys never on nodes | A network dependency on every suspend and resume; one per cloud | Later: the header's key id and wrapped key are where a KMS plugs in |
| Keys derived per pool from the router key | Nothing new to distribute | Rotating the router key would make every snapshot unreadable | Rejected |
| `age` format | Reviewed format | A new dependency for what 60 lines of `ring` do; no per-path binding | Rejected |

## Compatibility

- **Old snapshots** (no magic) restore as before unless `require_encryption` is set.
- **Rolling upgrade.** A chunk on an older release can't read an encrypted snapshot. Set the key
  after every chunk runs this release; the upgrade test (0.3.x to this release) checks that order.
- **Records and `basera snapshots restore`** read encrypted and plain snapshots alike.

## Open questions

1. Whether to encrypt checkpoints at rest on the node too (pack, encrypt, delete runsc's files
   between suspend and upload). It would close the window where a node's disk holds plain
   memory, at the cost of a pack on every local suspend. Node disk encryption covers it today.
