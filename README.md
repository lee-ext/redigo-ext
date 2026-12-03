# redigo-ext

redigo-ext is a Go 1.27+ Redis and Valkey client forked from Redigo. The `redigox` package provides generic query methods for standalone and cluster connections.

The `redigox` package also provides connection pooling, pipelining, transactions, Pub/Sub, and Lua script helpers.

## Quick start

Run this example from a checkout of the fork using Go 1.27.0 or later. The module currently uses the path declared in [`go.mod`](go.mod).

```go
package main

import (
	"fmt"
	"log"

	"github.com/gomodule/redigo/redigox"
)

func main() {
	pool, err := redigox.DialPool("tcp", "127.0.0.1:6379")
	if err != nil {
		log.Print(err)
		return
	}
	defer pool.Close()

	conn := pool.Get()
	defer conn.Close()

	name, present, err := conn.Cmd("GET", "user:42:name").Get[string]()
	if err != nil {
		log.Print(err)
		return
	}
	if present {
		fmt.Println(name)
	}
}
```

Share the pool across goroutines and borrow a `QueryConn` with `pool.Get()` for each operation. For a single typed command, `pool.Get().OnceCmd("GET", key).Get[string]()` returns the connection automatically. Close it yourself when you use the same connection for multiple commands. `pool.Do` borrows and returns a connection for one raw command.

Cleanup errors are written to standard error by default. Use `redigox.SetErrorHandler(func(err error) { log.Print(err) })` to route them to your own logger, or pass `nil` to disable reporting.

`Get[T]` returns a value and a presence flag. Use `GetSlice[T]` for lists of values with per-item presence flags, `GetMap[K, V]` for alternating key-value replies such as `HGETALL`, and the tuple methods for replies with fields of different types.

## Pipelines

```go
conn := pool.Get()
defer conn.Close()

keys := []string{"user:42:name", "user:43:name"}
for _, key := range keys {
	if err := conn.Send("GET", key); err != nil {
		log.Print(err)
		return
	}
}
if err := conn.Flush(); err != nil {
	log.Print(err)
	return
}
for _, key := range keys {
	name, present, err := conn.Receive().Get[string]()
	if err != nil {
		log.Print(err)
		return
	}
	if present {
		fmt.Println(key, name)
	}
}
```

`Cmd` executes the command immediately, and `Receive` reads the next reply immediately. Both return a `Result` that can be decoded more than once. For a pipeline, flush the batch and read one reply per command in order. Closing a pooled connection can flush pending commands and drain their replies. Use `conn.Raw()` for APIs that require the underlying connection, such as Pub/Sub or explicit cluster binding.

## Cluster

```go
cluster, err := redigox.DialCluster([]string{"127.0.0.1:7000", "127.0.0.1:7001"})
if err != nil {
	log.Print(err)
	return
}
defer cluster.Close()

conn := cluster.Get()
defer conn.Close()

value, present, err := conn.Cmd("GET", "user:42:name").Get[string]()
if err != nil {
	log.Print(err)
	return
}
if present {
	fmt.Println(value)
}
```

`DialCluster` discovers hash slots and creates per-node pools on demand. A connection borrowed with `cluster.Get()` pins to one node. `cluster.Do` follows `MOVED` and `ASK` redirects for a single raw command and releases the connection when finished. Multi-key commands require their keys to share a hash slot. Use a common hash tag such as `{user:42}`.

## Integration tests

The data type integration test connects to Redis or Valkey at `127.0.0.1:6379`. Set `REDIGOX_TEST_USERNAME` and `REDIGOX_TEST_PASSWORD` for the `go test ./test` process. The test skips if both variables are unset and deletes any keys it creates. [Test source](test/data_types_test.go)

## Contributing

See [CONTRIBUTING.md](.github/CONTRIBUTING.md).

## License

Redigo is available under the [Apache License, Version 2.0](LICENSE). The cluster client is based on mna/redisc and includes its [BSD 3-Clause license](legacy/redisc/LICENSE).
