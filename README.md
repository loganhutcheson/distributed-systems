# Distributed Systems in Go

My MIT 6.5840 (6.824) labs. [Write-up](https://loganhutcheson.com/2026/10/31/distributed-systems.html)

| Lab | What | Tests |
| --- | --- | --- |
| [kv-server](kv-server/) | Key-value server over RPC | `cd kv-server/src && go test -race ./kvsrv` |
| [map-reduce](map-reduce/) | MapReduce coordinator and workers | `cd map-reduce/src/main && bash test-mr.sh` |
| [raft](raft/) | Raft: election, replication, persistence, snapshots | `cd raft/src/raft && go test -race` |

All tests pass. MIT provided the scaffolding and tests; my code is in `kvsrv/`, `mr/` and `raft/raft.go`. [an_ode_to_agents_revised.txt](an_ode_to_agents_revised.txt) compares building Raft with agents in 2025 and 2026.
