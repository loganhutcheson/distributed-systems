# MapReduce

Coordinator and worker implementation of MapReduce in Go for [MIT 6.824 Lab 1](https://pdos.csail.mit.edu/6.824/labs/lab-mr.html), with atomic intermediate outputs and crash/timeout task reassignment.

## Run and test

```sh
cd src/main

# Run the full lab test suite (requires Go plugin support)
bash test-mr.sh

# Or build and run manually with the word-count plugin
go build -buildmode=plugin ../mrapps/wc.go
go run mrcoordinator.go pg-*.txt
go run mrworker.go wc.so
```

## References

- [MIT 6.824 MapReduce Lab](https://pdos.csail.mit.edu/6.824/labs/lab-mr.html)
