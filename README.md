# Distributed File System with Fault Tolerance (Go)

A fault-tolerant distributed file system in the style of GFS and HDFS, written in
Go with only the standard library. One master holds the metadata and any number
of datanodes hold the data. Files are split into checksummed chunks, replicated
3x through a write pipeline, and repaired automatically when nodes crash or
disks corrupt data.

The project started as a single-process C++ simulation, where a "node" was a
folder and a "failure" was a boolean. It has been rewritten so that nodes are
real processes talking over the network and failures are real (`kill -9`,
flipped bytes on disk). See [docs/DESIGN.md](docs/DESIGN.md) for the full design
and the list of bugs in the original version.

## What it tolerates

| Failure | What happens |
|---|---|
| A datanode crashes | Reads fail over to another replica immediately. The master declares the node dead after the heartbeat timeout and re-replicates its chunks to restore 3 copies |
| Two datanodes crash | Every chunk still has at least one copy. Repair restores as many copies as live nodes allow |
| A node dies during a write | The pipeline skips it. The write succeeds once 2 copies exist, and repair adds the third |
| Bit rot or a corrupted chunk on disk | CRC-32C catches it on read (the client uses another replica) or during a background scrub. The bad copy is quarantined and replaced |
| The master crashes | The namespace is recovered from an fsynced write-ahead log and snapshot. Chunk locations are rebuilt from datanode block reports |
| A dead node comes back with stale copies | Surplus replicas are trimmed back to 3 |
| An upload is abandoned, or a file is deleted while a node is down | Orphan chunks are garbage collected from block reports |

## Quick start

Requires Go 1.24+.

```bash
make build      # -> bin/dfs
```

```bash
make demo       # starts a real 5-process cluster and walks through every failure above
```

### Running a cluster by hand

Start each process in its own terminal:

```bash
bin/dfs master -data ./data/master
```

```bash
bin/dfs datanode -id dn1 -listen :9101 -data ./data/dn1
```

```bash
bin/dfs datanode -id dn2 -listen :9102 -data ./data/dn2
```

```bash
bin/dfs datanode -id dn3 -listen :9103 -data ./data/dn3
```

```bash
bin/dfs datanode -id dn4 -listen :9104 -data ./data/dn4
```

For nodes on different machines, pass `-master http://MASTER:9000` to every
datanode and `-advertise http://THIS_HOST:PORT` so peers can reach it.

### Client commands

The client finds the master through `-master` or `$DFS_MASTER` (default `http://127.0.0.1:9000`).

| Command | Description |
|---|---|
| `dfs put [-f] [-chunk-size 4MiB] [-parallel 8] <local> [name]` | Upload (`-f` overwrites) |
| `dfs get [-parallel 8] <name> [local]` | Download with every chunk checksum-verified |
| `dfs rm <name>` | Delete a file and garbage collect its chunks |
| `dfs ls [prefix]` | List files |
| `dfs stat <name>` | Show chunks, checksums and live replicas |
| `dfs status` | Show cluster health, per-node state and repair progress |

Add `-v` to `put` and `get` to log retries, failovers and corrupt replicas.

```
$ dfs stat datasets/original.bin
#  CHUNK             SIZE     CRC32C    LIVE REPLICAS
0  51dc1f3e1ab111a8  4.0 MiB  87234444  dn3,dn2,dn4
1  32d8ae05c527139a  4.0 MiB  09b905c6  dn3,dn4,dn1
...
$ kill -9 <dn1>          # a few seconds later:
$ dfs status
cluster:           HEALTHY
...
NODE  STATE  CHUNKS  USED      LAST HEARTBEAT  ADDR
dn1   DEAD   8       0 B       4.9s ago        http://127.0.0.1:9101
dn2   alive  10      40.0 MiB  400ms ago       http://127.0.0.1:9102
dn3   alive  10      40.0 MiB  400ms ago       http://127.0.0.1:9103
dn4   alive  10      40.0 MiB  400ms ago       http://127.0.0.1:9104
```

## Important flags

| Flag | Default | Meaning |
|---|---|---|
| `master -replication` | 3 | Target copies per chunk |
| `master -min-replicas` | 2 | Copies a write must reach to be acknowledged |
| `master -heartbeat-timeout` | 10s | Silence after which a datanode is declared dead |
| `master -safe-mode` | = heartbeat-timeout | After startup, wait for block reports before repairing |
| `datanode -heartbeat` | 2s | Heartbeat and block report interval |
| `datanode -scrub-interval` | 5m | Pause between full checksum scans (0 disables) |

## Tests

```bash
make race    # unit and end-to-end tests under the race detector
```

The end-to-end tests in `internal/cluster` start a real master and real
datanodes over loopback HTTP, then inject failures while they run:

- Single and double node crashes, with re-replication to the remaining nodes
- Reads that fail over before the master has noticed a crash
- Writes with a dead node in the pipeline the master still thinks is alive
- Corruption of 2 of 3 replicas, which must still return correct bytes
- Scrubber detection, then quarantine, then repair
- Master restart, with recovery from the WAL and snapshot
- A rejoining node, after which surplus replicas are trimmed
- Overwrite and delete garbage collection, write quorum refusal, and 16 concurrent clients

The unit tests cover the WAL (torn tails, mid-log corruption, a crash between
snapshot and truncate) and the chunk store (checksum rejection, quarantine,
torn files).

## Performance

`make bench`, measured on a 4-vCPU cloud VM with 4 datanodes on one host, 3x
replication and 4 MiB chunks:

| Operation | Throughput |
|---|---|
| Write a 64 MiB file (each chunk fsynced on 3 nodes) | ~248 MB/s |
| Read a 64 MiB file (every chunk CRC-verified) | ~3.2 GB/s (page cache) |

Several things make it fast: chunks transfer in parallel, the write pipeline
sends each byte over each link only once, CRC-32C uses hardware instructions,
datanodes serve chunks with `sendfile(2)`, and the master never touches file
data.

## Project layout

```
cmd/dfs/                 single binary: master, datanode and client commands
internal/proto/          wire types, chunk IDs, checksums
internal/master/         namespace, WAL and snapshot, heartbeats, repair loop
internal/datanode/       chunk store, pipelined writes, scrubber
internal/client/         chunking, parallel transfer, failover
internal/cluster/        end-to-end fault-injection tests and benchmarks
scripts/demo.sh          multi-process fault-tolerance walkthrough
docs/DESIGN.md           design deep-dive
```

## Known limitations

The master is a single point of failure for *availability*, though not for
durability: its log survives crashes. Making it highly available needs Raft
replication of the log. Placement has no rack awareness. Files are immutable
(write once, overwrite whole). There is no authentication or TLS. The design
doc covers each of these and how production systems handle them.

## Author

Abhinav. Started as a CSE316 project.
