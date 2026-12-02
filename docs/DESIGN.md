# Design: building a fault-tolerant distributed file system

This document explains how the system works and why each piece exists. Each
section covers the problem first, then why the obvious fix fails, then the
mechanism, then what can still go wrong.

---

## 1. The problem

One disk fails eventually. One machine reboots, loses power, gets a kernel panic or
drops off the network. If a file lives in exactly one place, every one of those
events makes it unavailable or destroys it.

A distributed file system spreads files across many machines so that:

1. **Durability**: losing a machine (or several) loses no data.
2. **Availability**: a machine being down does not block reads or writes.
3. **Integrity**: bytes that rot on disk or get mangled in transit are
   detected and never returned to a user.
4. **Self-healing**: after a failure the system restores its own redundancy
   without a human.

### Why the original C++ version did not solve it

The first version modelled a "node" as a folder and a "failure" as a boolean.
Every node shared one disk and one process, so no real failure could ever be
tested. Beyond that, these bugs were reproduced before the rewrite:

| Bug | Effect |
|---|---|
| Re-replication copied files *into failed nodes' folders* and counted them as healthy | With 2 of 4 nodes "failed" the system reported 3 replicas while only 1 existed |
| Repair only triggered below 2 live replicas, not below 3 | A single failure was never repaired |
| `fail` with no argument reused the previous argument; `fail abc` called `stoi` unchecked | Process aborted (`std::invalid_argument`) |
| `getline` result unchecked | On EOF the REPL spun forever (267 MB of prompts in 2 s) |
| File name `a:b` broke the `name:ids` metadata format | On restart, *every file after it* vanished from metadata |
| File names used as paths (`node_1 / name`) | `/abs/path` resolved to the source itself; `../x` escaped the node folder |
| Metadata rewritten in place, no fsync | A crash mid-write truncated the whole namespace |
| No checksums | A corrupted replica was served silently |
| Re-upload did not remove copies on nodes outside the new placement | Orphaned files forever |
| `.gitignore` listed `dfs`, binary was `DFS` | Compiled binary committed to git |

---

## 2. Architecture

```
                         metadata only (JSON/HTTP)
            ┌──────────────────────────────────────────────┐
            │                                              ▼
       ┌────────┐   allocate / commit / lookup      ┌─────────────┐
       │ client │ ────────────────────────────────▶ │   master    │
       └────────┘                                   │ namespace   │
            │ chunk bytes (never through master)    │ WAL+snapshot│
            ▼                                       │ locations   │
       ┌────────┐  pipeline  ┌────────┐  pipeline  │ (in memory) │
       │  dn1   │ ─────────▶ │  dn3   │ ─────────▶ └─────────────┘
       └────────┘            └────────┘   ┌────────┐     ▲
            ▲                      ▲      │  dn4   │     │ heartbeat + block report
            └──────────────────────┴──────┴────────┴─────┘ ◀── commands in reply
```

There are three roles, all built into one binary:

- **Master**: owns the *namespace*, meaning which files exist and which
  chunks make up each one. It knows where every chunk is, detects dead nodes
  and drives repair. It never handles file bytes, so it doesn't become a
  bandwidth bottleneck.
- **Datanode**: stores *chunks*, which are immutable blobs of up to 64 MiB
  (4 MiB by default). It serves reads, forwards writes down a pipeline, heartbeats
  to the master and scrubs its own disk.
- **Client**: splits files into chunks, uploads and downloads them in
  parallel directly with datanodes, and verifies every byte.

This split between metadata and data is the same one GFS and HDFS use. It
works because metadata is small (about 50 bytes per chunk) and data is large.

---

## 3. Chunks: why files are split

**Problem.** A 10 GB file on one node can only be read at that node's disk
speed, and one failure takes all of it out.

**Mechanism.** Each file is cut into fixed-size chunks with random 64-bit IDs,
and each chunk gets its own set of replicas on different nodes. A download
fetches 8 chunks at once from different nodes, so throughput grows with the
cluster. Memory use is bounded: each worker owns one chunk-sized buffer, no
matter how large the file is.

**Why the chunks are immutable.** A chunk is never modified, only created and
deleted. Overwriting a file creates new chunks and atomically swaps the file's
chunk list. This removes a whole class of distributed-systems problems:

- No "stale replica" can hold an older version of the same chunk, so GFS-style
  version numbers aren't needed.
- Retrying a write is idempotent, since the same ID with the same bytes is a no-op.
- Any replica is as good as any other, so a read can go anywhere.

The trade-off is that files cannot be appended to or edited in place. Amazon S3
objects work the same way.

---

## 4. The write path

```
client                master                 dn2            dn4            dn1
  │  allocate(size)     │                      │              │              │
  │────────────────────▶│ pick 3 least-loaded  │              │              │
  │◀── id, [dn2,dn4,dn1]│ live nodes           │              │              │
  │  PUT chunk, pipeline=dn4,dn1               │              │              │
  │───────────────────────────────────────────▶│ write+forward│              │
  │                                            │─────────────▶│ write+forward│
  │                                            │              │─────────────▶│
  │                                            │              │◀── [dn1] ────│
  │                                            │◀─[dn4,dn1]───│              │
  │◀──────────── stored=[dn2,dn4,dn1] ─────────│              │              │
  │  commit(name, chunks+replicas)             │              │              │
  │────────────────────▶│ fsync WAL, then make file visible   │              │
```

### 4.1 Pipelined (chain) replication

**Why not have the client send three copies?** The client's uplink would carry
every byte three times. With a pipeline the client sends each byte once, each
datanode forwards it while it is still arriving, and every network link carries
the data once. `datanode.handlePut` does this with an `io.TeeReader` into an
`io.Pipe` that streams to the next hop. One stream is written to local disk and
to the next node at the same time.

### 4.2 Checksums end to end

The client computes a CRC-32C of each chunk and sends it in a header. Every
datanode recomputes it while receiving and refuses to commit on a mismatch. The
master records the checksum, and every later read and repair copy is checked
against that one value. Corruption can therefore enter at any point (client
RAM, network, disk) and still never become an accepted replica.

CRC-32C was chosen over SHA-256 because it has hardware support (SSE4.2 on
x86) and runs at several GB/s. It is designed to detect accidental corruption,
which is the threat here. Malicious tampering would need a cryptographic hash.

### 4.3 Crash-safe local writes

A datanode writes to `tmp/`, fsyncs the file, `rename`s it into `chunks/`, and
fsyncs the directory. On POSIX filesystems `rename` is atomic, so after a crash a chunk is either
fully present under its real name or absent. A half-written chunk is never
served. Leftover temp files are deleted at startup.

### 4.4 When nodes fail during a write

- **Head unreachable** (connection refused). The client holds the chunk in
  memory, so it resends to the next node in the list, which becomes the new head.
- **A middle node unreachable.** The upstream datanode notices before sending
  a single byte, skips it and forwards to the node after it
  (`forwardChain`).
- **A node dies mid-stream.** The bytes already sent can't be replayed, so the
  upstream node stops forwarding but still completes its own write. The client
  gets a shorter `stored` list.
- **Quorum.** The commit succeeds if each chunk reached `min-replicas` nodes
  (2 by default). The master's repair loop brings it up to 3 later. Below
  quorum, the client gets a fresh allocation that avoids the failed nodes.

The trade-off: `min-replicas = 2` keeps writes available with one node down
while never acknowledging a write that exists in only one place. Setting it to
3 is stricter and less available. Setting it to 1 is faster, but a single disk
failure right after the write loses data.

### 4.5 Atomic visibility

A file does not exist until `commit`. Before that, its chunks are tracked as
*pending* by the master. Readers see the old version or nothing, never half a
file. If the client dies mid-upload, the pending chunks expire and are
garbage collected (section 7).

---

## 5. Master durability: write-ahead log and checkpoint

**Problem.** The namespace is the one thing that cannot be rebuilt from the
datanodes. Chunks without a name are just anonymous blobs.

**Why rewriting a metadata file fails.** A crash halfway through rewriting the
file destroys the whole namespace, which is what the C++ version did.

**Mechanism** (`master/journal.go`):

1. Every mutation (`put`, `delete`) is appended to `wal.log` as
   `<crc32c> <json>\n` and **fsynced before it is acknowledged**.
2. On startup, the snapshot is loaded and the WAL replayed on top of it.
3. A crash during an append leaves a torn last line (no newline, or a bad
   CRC). That write was never acknowledged, so replay truncates it. Corruption
   *in the middle* of the log is refused, because skipping it could resurrect
   deleted files.
4. Every N records the namespace is written to `snapshot.json` with the
   temp + fsync + rename pattern, and the WAL is truncated. Records carry
   sequence numbers, so a crash between the snapshot and the truncation is
   harmless: replay skips records the snapshot already covers.

### What the master deliberately does not persist

The master does not persist **chunk locations**. The datanodes are the source of
truth for what they hold, and each heartbeat carries a full *block report*.
Persisting locations would create a second copy of that truth, which drifts
whenever a disk dies, a chunk gets quarantined or a node is rebuilt. GFS
made the same choice.

### Safe mode

After a restart the master knows every file but no locations. If it
started repairing right away, it would see every chunk at zero replicas and
trigger a replication storm. So it spends one heartbeat-timeout in **safe mode**,
collecting block reports and doing no repair or garbage collection.

---

## 6. Failure detection and self-healing

### 6.1 Heartbeats

Every datanode POSTs a heartbeat every interval (2 s by default) with its full
chunk list. If a node stays silent for `heartbeat-timeout` (10 s by default), the
master declares it dead.

**The core trade-off.** A short timeout repairs faster but can mistake a
long GC pause or a network blip for a death, which triggers unnecessary
re-replication. A long timeout is calmer but leaves data with fewer copies for
longer. Since this design never acknowledges a write below 2 copies,
it can afford a moderately long timeout.

A remote node that has stopped and one that is merely slow cannot be told
apart in finite time; this is the core impossibility result of distributed
systems. The system copes by making repair *safe to do unnecessarily*. If a
"dead" node comes back, the extra replicas are simply trimmed.

### 6.2 Commands travel on heartbeat replies

The master never opens a connection to a datanode. It queues commands
(`replicate`, `delete`, `verify`) and returns them in the reply to the next
heartbeat. This works through NAT and firewalls, rate-limits the master's
outbound work, and means a command can never reach a node the master
considers dead.

### 6.3 The reconcile loop is level-triggered

`master/reconcile.go` does not react to events like "node X died". Every tick
it compares the desired state (every chunk has R live replicas) with the
observed state from heartbeats and closes the gap:

| Observed | Action |
|---|---|
| 0 live replicas | Mark it missing. Nothing to copy from; it returns if a holder returns |
| `< min(R, live nodes)` | Pick a random live source and the least-loaded live target, then send the target `replicate` |
| `> R` | Tell the most-loaded holder to `delete` one copy |

Level-triggered (state-based) instead of edge-triggered (event-based) is the
most important robustness decision in the system. A lost command, a crashed
datanode mid-copy or a restarted master needs no special recovery code. The
gap is still there on the next tick, so it gets fixed then. Kubernetes
controllers work the same way.

Details that prevent repair from making things worse:

- **Priority.** Chunks with 1 live copy are repaired before chunks with 2.
- **Throttling.** At most N concurrent repairs land on any node, so a failure
  doesn't turn into a self-inflicted overload.
- **One task per chunk.** It has a deadline and is rescheduled if the copy
  never shows up in the target's block report.
- **Pull, verified.** The target fetches from the source and checks the
  master's checksum. A silently corrupt source therefore cannot spread its
  corruption.
- **Immediate accounting.** Placement and trimming update an in-memory
  `reserved` estimate immediately. Without it, every allocation in a burst
  (and every trim) would pick the same node until the next heartbeat.

### 6.4 Silent corruption: scrubbing and client reports

Disks return wrong bytes without reporting an error (bit rot, firmware bugs,
misdirected writes). There are two detectors:

1. **Scrubber.** Each datanode periodically re-reads every chunk and checks its
   CRC. A bad chunk is moved to `corrupt/` (kept for forensics, never served).
   It vanishes from the next block report and the master re-replicates it from a good copy.
2. **Client reads.** The client verifies every chunk. On a mismatch it tries the
   next replica and reports the bad one. The master doesn't blindly trust the
   report (the client's own RAM may be faulty). It sends that datanode a
   `verify` command, and only the datanode's own re-check quarantines the chunk.

---

## 7. Garbage collection

Orphan chunks come from deleted files, overwrites, abandoned uploads, trimmed
surplus replicas, and nodes that were dead while their files were deleted.

Instead of tracking every orphan, the master answers a simpler question on
each block report: *is this chunk part of a committed file or a pending upload?*
If not, it gets a `delete` command. Like the repair loop, this is state-based and
covers every case at once, including ones nobody anticipated. It is suspended
during safe mode, when the master doesn't yet know enough to judge.

---

## 8. What can still go wrong (honest limits)

| Limit | Why | How real systems solve it |
|---|---|---|
| **Single master** | If it is down, no metadata operations happen. Data is safe (WAL), but availability is not | Replicate the master's log with Raft (etcd, HDFS HA with a quorum journal, CockroachDB) |
| **Full block report on every heartbeat** | Fine for thousands of chunks, wasteful for millions | Incremental reports plus a periodic full report (HDFS) |
| **No rack or zone awareness** | Three replicas can land in one rack that loses power | Topology-aware placement, such as one local and two in a remote rack (HDFS) |
| **Immutable files** | No append or random writes | Leases and chunk versions (GFS record append) |
| **No auth or TLS** | Anyone on the network can read and write | mTLS between nodes, signed tokens for clients |
| **A flat key namespace** (`a/b/c` is one key) | No directories to rename atomically | A hierarchical namespace tree with path locks |
| **Locations held in RAM** | About 100 bytes per chunk replica | The same holds for HDFS's NameNode, which is why chunk sizes are large |

---

## 9. Code map

| File | Responsibility |
|---|---|
| `internal/proto/proto.go` | Wire types, chunk IDs, CRC-32C, name validation |
| `internal/master/journal.go` | WAL, snapshots, torn-write recovery |
| `internal/master/master.go` | Namespace, heartbeats and block reports, allocation, commit, delete |
| `internal/master/reconcile.go` | Failure detection, re-replication, surplus trimming |
| `internal/datanode/store.go` | Atomic chunk files, header and index, verify and quarantine |
| `internal/datanode/datanode.go` | HTTP, pipelined writes, heartbeats, commands, scrubber |
| `internal/client/client.go` | Chunking, parallel transfer, retries, failover, verification |
| `internal/cluster/*_test.go` | End-to-end tests with injected crashes, corruption and restarts |
| `cmd/dfs/main.go` | CLI and server entry points |
