# Distributed Systems in Go

MIT 6.5840 / 6.824 labs consolidated into one repository with full Git history. Read the project write-up at [loganhutcheson.com/2026/10/31/distributed-systems.html](https://loganhutcheson.com/2026/10/31/distributed-systems.html).

| Lab | Focus | Status |
| --- | --- | --- |
| [kv-server](kv-server/) | Linearizable RPC `Get`/`Put`/`Append`, retries, duplicate suppression | Race-enabled suite passes |
| [map-reduce](map-reduce/) | Workers, task scheduling, partitioning, timeout reassignment | Full `test-mr.sh` suite passes |
| [raft](raft/) | Leader election (3A), log replication (3B), persistence (3C), snapshots (3D) | All 28 tests pass under `-race` |

Also includes [`an_ode_to_agents_revised.txt`](an_ode_to_agents_revised.txt), a short reflection comparing agentic development on Raft across 2025 and 2026.

## Verification

Run inside each lab's `src/` directory:

```sh
# Key/value server
cd kv-server/src && go test -race ./kvsrv -count=1

# MapReduce (requires Go plugin support)
cd map-reduce/src/main && bash test-mr.sh

# Raft (3A–3D)
cd raft/src/raft && go test -race -count=1
```

## Attribution

Scaffolding and test harnesses come from [MIT 6.824 / 6.5840](https://pdos.csail.mit.edu/6.824/). My implementations live in `kv-server/src/kvsrv/`, `map-reduce/src/mr/`, and `raft/src/raft/raft.go`. The original standalone repositories remain archived as read-only history; these are learning implementations, not production services.
