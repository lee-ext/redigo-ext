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

	conn := pool.GetQuery()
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

Share the pool across goroutines and borrow a connection with `GetQuery`, `GetPubSub`, or `GetStream` on either a pool or a cluster. Call `Close` after use. Use `pool.GetQueryWithContext(ctx)` to limit how long borrowing a query connection can take. `Dial` and `DialURL` return a direct `QueryConn`.

Use `conn.Cmd(command, args...).Err()` when you only need to check for a command error.

Cleanup errors are written to standard error by default. Use `redigox.SetErrorHandler(func(err error) { log.Print(err) })` to route them to your own logger, or pass `nil` to disable reporting.

`Get[T]` returns a value and a presence flag. Use `GetSlice[T]` for lists of values with per-item presence flags, `GetMap[K, V]` for alternating key-value replies such as `HGETALL`, and the tuple methods for replies with fields of different types.

Use `Result.ScanStruct` or `Result.ScanSlice` when decoding into a Go struct or slice by reflection.

## Pipelines

```go
conn := pool.GetQuery()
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

`Cmd` executes the command immediately, and `Receive` reads the next reply immediately. Both return a `Result` that can be decoded more than once. For a pipeline, flush the batch and read one reply per command in order. Closing a pooled connection can flush pending commands and drain their replies. Use `conn.Bind(keys...)` to select the cluster node before starting a pipeline or transaction.

## Pub/Sub

Keep a dedicated connection for subscriptions and publish on a separate connection. `Receive()` and `ReceiveWithContext(ctx)` each return a `PubSubMsg`, `Subscribe`, or `PubSubPong`. Direct, pattern, and shard messages all report `"message"` from `PubSubKind()`. Use `PubSubMsg.Get[T]()` to convert the payload, or read `Data` for the original bytes. [Redis Pub/Sub](https://redis.io/docs/latest/develop/pubsub/)

```go
sub := pool.GetPubSub()
defer sub.Close()

if err := sub.Subscribe("orders"); err != nil {
	log.Print(err)
	return
}
for {
	event, err := sub.ReceiveWithContext(ctx)
	if err != nil {
		log.Print(err)
		return
	}
	switch event := event.(type) {
	case redigox.PubSubMsg:
		payload, err := event.Get[string]()
		if err != nil {
			log.Print(err)
			return
		}
		fmt.Println(event.Channel, payload)
	case redigox.Subscribe:
		fmt.Println(event.PubSubKind(), event.Channel)
	case redigox.PubSubPong:
		fmt.Println(event.Data)
	}
}
```

For sharded Pub/Sub, use `SSubscribe` and `SUnsubscribe`, and publish with `Cmd("SPUBLISH", channel, payload)` on a separate query connection. In a cluster, call `SSubscribe` first on a fresh subscription connection to route it by channel slot. Pass channels from one slot per call and use separate connections for channels served by different nodes. [Redis sharded Pub/Sub](https://redis.io/docs/latest/develop/pubsub/#sharded-pubsub)

## Lua scripts

```go
script := redigox.NewScript(1, "return {KEYS[1], tonumber(ARGV[1])}")
conn := pool.GetQuery()
defer conn.Close()

row, present, err := conn.Eval(script, "orders:42", "7").GetT2[string, int64]()
if err != nil {
	log.Print(err)
	return
}
if present[0] && present[1] {
	fmt.Println(row.V0, row.V1)
}
```

`Eval` returns the same `Result` as `Cmd`. It tries `EVALSHA` first and runs `EVAL` when Redis returns `NOSCRIPT`. Use `EvalWithContext` to pass a deadline or cancellation signal. To queue a script in a pipeline, use `script.Send(conn, args...)` and decode the reply with `conn.Receive()`. [EVALSHA](https://redis.io/docs/latest/commands/evalsha/) · [EVAL](https://redis.io/docs/latest/commands/eval/)

## Streams

```go
stream := pool.GetStream()
defer stream.Close()

batches, err := stream.ReadWithContext(ctx, 10, time.Second,
	redigox.StreamCursor{Key: "orders", ID: "0"},
)
if err != nil {
	log.Print(err)
	return
}
for _, batch := range batches {
	for _, message := range batch.Messages {
		for _, field := range message.Fields {
			fmt.Println(batch.Name, message.ID, field.V0, field.V1)
		}
	}
}
```

`Read` and `ReadGroup` return a nil slice when the server returns no entries. Use `ReadWithContext` or `ReadGroupWithContext` to pass a deadline or cancellation signal. A blocking read occupies its connection until it returns. For a consumer group, use cursor ID `>` to read new entries and call `Ack` after processing them. In a cluster, streams read together must share a slot. [XREAD](https://redis.io/docs/latest/commands/xread/) · [XREADGROUP](https://redis.io/docs/latest/commands/xreadgroup/)

Use `message.GetField[int64]("user_id")` to decode the first field with that name. A missing or null field returns the zero value, `false`, and a nil error.

## Cluster

```go
cluster, err := redigox.DialCluster([]string{"127.0.0.1:7000", "127.0.0.1:7001"})
if err != nil {
	log.Print(err)
	return
}
defer cluster.Close()

conn := cluster.GetQuery()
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

`DialCluster` discovers hash slots and creates per-node pools on demand. The first `Cmd` on an unbound cluster query connection follows `MOVED` and `ASK` redirects and retries `TRYAGAIN`. After binding, the connection stays on that node for subsequent commands. Multi-key commands require their keys to share a hash slot. Use a common hash tag such as `{user:42}`.

## Tests

Run `go test -race ./...` with `redis-server` available. Integration tests live in `test`, the white-box suite lives in `test/testdata`, and the mock Redis server and its RESP codecs live in `test/redisfixture`. The runner uses a Go overlay to compile the white-box suite in `redigox`. Run the PING benchmark with `go test -v ./test -run '^TestWhitebox$' -whitebox.bench '^BenchmarkDoPing$'`.

The data type, Stream, and Pub/Sub integration tests connect to Redis or Valkey at `127.0.0.1:6379`. Set `REDIGOX_TEST_USERNAME` and `REDIGOX_TEST_PASSWORD` for the `go test ./test` process. The tests skip if both variables are unset and delete any keys they create. [Test source](test)

## Contributing

See [CONTRIBUTING.md](.github/CONTRIBUTING.md).

## License

Redigo is available under the [Apache License, Version 2.0](LICENSE). The cluster client is based on mna/redisc and includes its [BSD 3-Clause license](legacy/redisc/LICENSE).
