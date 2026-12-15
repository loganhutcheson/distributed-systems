# Raft

Raft consensus implementation in Go (`src/raft/raft.go`) for [MIT 6.5840 Lab 3](https://pdos.csail.mit.edu/6.824/labs/lab-raft1.html), covering leader election (3A), log replication (3B), persistence (3C), and log compaction/snapshots (3D).

## Test

```sh
cd src/raft && go test -race -count=1
```

## References

- [In Search of an Understandable Consensus Algorithm (Extended Version)](https://pdos.csail.mit.edu/6.824/papers/raft-extended.pdf)
- [MIT 6.5840 Raft Lab](https://pdos.csail.mit.edu/6.824/labs/lab-raft1.html)
