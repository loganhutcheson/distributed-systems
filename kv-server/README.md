# Key/Value Server

Linearizable RPC key/value server (`Get`, `Put`, `Append`) in Go for [MIT 6.5840 Lab 2](https://pdos.csail.mit.edu/6.824/labs/lab-kvsrv1.html), handling unreliable networks via client IDs, sequence-number deduplication, and retry loops.

## Test

```sh
cd src && go test -race ./kvsrv -count=1
```

## References

- [MIT 6.5840 KV Server Lab](https://pdos.csail.mit.edu/6.824/labs/lab-kvsrv1.html)
- [Linearizability: A Correctness Condition for Concurrent Objects (Herlihy & Wing, 1990)](https://cs.brown.edu/~mph/HerlihyW90/p463-herlihy.pdf)
