# NexusDB

**New offline studio** · [Open Offline-Studio.html](Offline-Studio.html) in a browser. Stop a replica, test quorum and watch it catch up. This self-contained snapshot uses saved report data. Browser changes are temporary. The original report and command-line tools remain available.

**New experiment** · [Could one register explain these concurrent replies?](STUDY.md) · [Recorded results](study.json)

A three-replica key-value store for studying how databases behave when processes crash. The live console lets you write a key, kill the elected leader and inspect how the surviving nodes preserve committed data.

![Measured local write latency and failover](results.svg)

## Start the live lab

On Windows with Python 3.12 installed, extract the entire folder and double-click **Start-NexusDB.cmd**. The launcher installs aiohttp into a local virtual environment on first use. Keep the terminal open and visit [the cluster console](http://127.0.0.1:8787). Stop it with Ctrl+C.

For manual setup, use a Python 3.11 or 3.12 virtual environment and run from this directory

```sh
python -m pip install -r requirements.txt
python studio.py
```

Use one instance per folder. Ports 8787 and 8791–8793 must be available. Data persists under data/raft/. Use disposable values only.

## A five-minute demonstration

1. Wait for three nodes online. The first committed entry is a no-op in the elected leader's term.
2. Write **course** with the value **distributed systems**. Inspect its index in each node's log. The bars show each commit index relative to the largest observed log end.
3. Click **Stop current leader**. Wait for a new leader and a higher term. Read **course** with GET. Write a different value while the first node is down.
4. Stop a second node. Try another PUT. One replica cannot commit or serve a quorum-confirmed read. A leader badge can linger briefly while the node detects quorum loss.
5. Restart both nodes. Compare their commit indexes and read **course** again. Restart the entire program to verify persistence. Export session events for a timeline of observed transitions.

The UI samples every 750 ms and can miss brief candidacies. An RPC timeout during a write leaves the result uncertain. Read the key after recovery before retrying.

## Two implementations

| Component | Paxos baseline | Raft lab |
|---|---|---|
| Entry point | python console.py | python studio.py |
| Coordination | Single serial proposer | Randomized elections among three peers |
| Transport | Multiprocessing pipes | HTTP over loopback TCP |
| Recovery | Coordinator replays accepted values | Peers repair conflicting suffixes and replay durable commits |
| Inspection | [Offline sample report](report.html) | Live role, term, commit index, recent log and events |

The original engine.py, console.py, report generator and tests remain available. Run `python dashboard.py` to rebuild the Paxos sample. The new protocol uses separate SQLite files and does not migrate the original store.

```mermaid
flowchart TD
  UI[Browser] --> G[Local gateway]
  G --> A[Replica 1]
  G --> B[Replica 2]
  G --> C[Replica 3]
  A <--> B
  B <--> C
  C <--> A
  A --> X[(SQLite 1)]
  B --> Y[(SQLite 2)]
  C --> Z[(SQLite 3)]
```

The gateway supervises processes and routes requests to the highest-term reported leader. It does not vote. Each node persists its current term, vote and log before acknowledging requests. A new leader appends a no-op. Only majority replication of a current-term entry advances the leader's commit index. Reads require a fresh quorum and a committed entry from the current term. Followers validate the preceding term and index, repair uncommitted suffixes and catch up in batches of 64. A full restart rebuilds the key map from each committed prefix.

## Experiment and interpretation

**Question** — Can a three-process store preserve acknowledged writes across leader failure and reject a write when only one replica remains?

Run `python benchmark.py` for an isolated trial using temporary stores. [Raw results](results.json) include every timed write. The bundled run used Linux and Python 3.12.16.

| Measure | Observed |
|---|---:|
| Sequential writes before failure | 100 |
| Median request latency | 2.055 ms |
| 95th percentile, nearest rank | 2.76 ms |
| Leader termination through first successful replacement write | 988.1 ms |
| Acknowledged keys verified after full restart | 101 of 101 |
| Minority write | Rejected and absent after restart |

Each latency includes gateway discovery and the two replication rounds used by a write. It excludes browser rendering. Failover includes polling for convergence and the replacement write. A single loopback run cannot establish performance on separate machines or prove consensus safety. Host scheduling, election randomness and storage affect results.

## Verification

```sh
python -m unittest -v
python benchmark.py
```

Tests cover the original coordinator, vote persistence, stale candidates, conflicting log repair, committed-prefix protection, leader termination, minority rejection, full restart, multi-batch catch-up, deletion and gateway controls. GitHub Actions repeats tests and captures browser screenshots as an artifact.

## Limits and next experiments

- The replicas share one host and power supply. The gateway is a single client entry point. Its termination ends the supervised processes.
- Membership is fixed. There is no snapshot compaction, client deduplication, multi-key transaction support or production authentication. Log growth increases restart cost.
- The dashboard displays recent log values. Keep it on loopback and avoid sensitive data. The event export covers the last 500 observations in the current tab.
- A useful follow-up would repeat trials under controlled network delay and partitions, then check operation histories for linearizability. This version tests process failures only.

## Interview discussion

Why can a new leader retain a committed write? Any two majorities overlap, and voters reject candidates whose logs are less up to date. Why does the surviving node refuse service? It cannot establish that another majority has not already elected a different leader. Why does a write sometimes time out even when the value exists? The client can lose its response after replication has succeeded.

## Partitions and concurrent clients

Select Isolate on the leader to stop incoming and outgoing Raft messages while the process stays visible. Heal to reconnect. The committed key snapshot displays up to 50 entries from the observed leader and can lag. Use GET for a quorum-confirmed read. The link view reflects configured reachability, not packet measurements.

Run `python concurrency.py` for four concurrent clients writing 20 distinct keys each. See throughput.json for one loopback measurement. The leader serializes writes. This is a small trial with no network delay injection.
