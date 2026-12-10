# aol

A simple immutable append only log in Go. aol is a rewrite of [wal](https://github.com/tidwall/wal) to allow only appends to a log.

## Features

- High durability
- Fast operations
- Batch writes

## Getting Started

### Installing

To start using `aol`, install Go and run `go get`:

```sh
$ go get -u github.com/arriqaaq/aol
```

This will retrieve the library.

### Example

```go
// open a new log file
log, err := Open("mylog", nil)

// write some entries
err = log.Write([]byte("first entry"))
err = log.Write([]byte("second entry"))
err = log.Write([]byte("third entry"))

// read an entry
data, err := log.Read(1,0)
println(string(data))  // output: first entry

// close the log
err = log.Close()
```

Batch writes:

```go
// write three entries as a batch
batch := new(Batch)
batch.Write(1, []byte("first entry"))
batch.Write(2, []byte("second entry"))
batch.Write(3, []byte("third entry"))

err = log.WriteBatch(batch)
```

### Concurrency and write ownership

A log directory allows exactly one active writer at a time, across goroutines
in one process and across separate processes on the same host. `Open` claims an
exclusive non-blocking ownership lock on the `LOCK` file inside the log
directory (`flock(2)` on Unix-like systems, `LockFileEx` on Windows) before
loading any segment. A competing `Open` fails immediately with the
[`ErrLocked`](https://pkg.go.dev/github.com/arriqaaq/aol#ErrLocked) sentinel
(wrapped, so `errors.Is(err, aol.ErrLocked)` works); the loser closes its lock
handle and creates no segment resources.

The lock is released automatically when the owning `Log` is `Close`d or when
the owning process exits, including an abnormal exit (`SIGKILL`), so the next
writer can open the same directory and continue from the persistent tail. If a
writer is interrupted mid-append, a truncated final frame in the tail segment
is trimmed on open (it belongs to a record that was never acknowledged); every
record whose `Write` returned successfully is present in its original order,
and segment rotation does not change that result.

### Inspiration

[wal](https://github.com/tidwall/wal) by [@tidwall](http://twitter.com/tidwall)
