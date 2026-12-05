# redigo-ext

redigo-ext is a Go 1.27+ Redis and Valkey client. The `redix` package provides generic query methods for standalone and cluster connections.

The `redix` package also provides connection pooling, pipelining, transactions, Pub/Sub, and Lua script helpers.

## Quick start

Use Go 1.27.0 or later. To install the package from the development branch, run `go get github.com/lee-ext/redigo-ext/redix@master`.

```go
package main

import (
	"fmt"
	"log"

	"github.com/lee-ext/redigo-ext/redix"
)

func main() {
	pool, err := redix.DialPool("tcp", "127.0.0.1:6379")
	if err != nil {
		log.Print(err)
		return
	}
	defer pool.Close()

	conn := pool.GetCmd()
	defer conn.Close()

	name, present, err := conn.Get("user:42:name").Exec().Get[string]()
	if err != nil {
		log.Print(err)
		return
	}
	if present {
		fmt.Println(name)
	}
}
```

Share the pool across goroutines and borrow a connection with `GetCmd`, `GetPubSub`, or `GetStream` on either a pool or a cluster. Call `Close` after use. Use `GetCmdWithCtx`, `GetPubSubWithCtx`, or `GetStreamWithCtx` to bind a context when acquiring a connection. A cluster selects a node on first use. For a direct `CmdConn`, use `DialContext` or `DialURLContext` to bind the context during dialing.

Connections use RESP2 by default. Pass `redix.DialProtocol(redix.RESP3)` to `Dial`, `DialURL`, `DialPool`, or `DialCluster` to negotiate RESP3 with `HELLO 3`. The server must support RESP3. Authentication and the client name can be sent in the handshake. [HELLO](https://redis.io/docs/latest/commands/hello/)

Use `conn.Cmd(command, args...).Err()` when you only need to check for a command error.

## Command builders

Common commands have dedicated builders. Options return a copy of the command. `Exec()` sends it on the same connection and returns the methods for its reply shape.

```go
conn, err := pool.GetCmdWithCtx(ctx)
if err != nil {
	log.Print(err)
	return
}
defer conn.Close()

status, written, err := conn.Set("user:42:name", "Ada").NX().PX(10_000).Exec().Get[string]()

names, present, err := conn.MGet("user:42:name", "user:43:name").Exec().MGet[string]()

fields, err := conn.HGetAll("user:42").Exec().GetMap[string, string]()
```

`written` is false when `SET NX` returns a null reply. `MGet` returns one presence flag per requested key. With `HGetAll`, use `GetMap` for a Go map or `MGetT2` for key-value pairs in reply order. Both methods support RESP2 and RESP3. Use `conn.Cmd(...)` for a raw command with the full `BaseRes` API.

Use `conn.ZRange(key, 0, -1).WithScores().Exec().GetMap[string, float64]()` to look up scores by member. Use `MGetT2` on the same result to keep reply order. Both methods also work with `ZPopMin` and `ZPopMax` in either RESP version.

## Reply conversion

Cleanup and background errors are written to standard error by default. Use `redix.SetErrLog(func(err error) { log.Print(err) })` to route them to your own logger, or pass `nil` to disable error logging.

`Get[T]` returns a value and a presence flag. `MGet[T]` decodes an array of values with per-item presence flags. `GetT2` through `GetT8` decode one tuple. `MGetT2` through `MGetT8` decode nested rows, while `MGetT2Flat` through `MGetT8Flat` group a flat array into rows. Each tuple has per-field presence flags.

Use `Get[redix.Value]()` to inspect a reply before converting it. `Value` retains the reply's RESP bytes. `Value.Kind()` describes the value, `Value.AsArray()` returns an `ArrayView` of array elements or map entries, and `Value.ToFloat64()` and related methods convert individual values.

Use `GetMap[K, V]` for RESP3 maps or nested key-value pairs. `MGetT2[A, B]` also accepts a RESP3 map and returns its pairs in reply order. Use `GetMapFlat[K, V]` for flat arrays of alternating keys and values, such as RESP2 `HGETALL`. `MGetT2Flat` retains the order of flat replies such as RESP2 `ZRANGE ... WITHSCORES`.

## Pipelines

```go
conn := pool.GetCmd()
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

`Cmd` executes the command immediately, and `Receive` reads the next reply immediately. Both return a `BaseRes` that can be decoded more than once. For a pipeline, flush the batch and read one reply per command in order. Closing a pooled connection can flush pending commands and drain their replies. Use `conn.Bind(keys...)` to select the cluster node before starting a pipeline or transaction.

## Pub/Sub

Keep a dedicated connection for subscriptions and publish on a separate connection. `Receive()` returns a `PubSubMsg`, `Subscribe`, or `PubSubPong`. Use `GetPubSubWithCtx(ctx)` to set the context for receives. Direct, pattern, and shard messages all report `"message"` from `PubSubKind()`. Use `PubSubMsg.Get[T]()` to convert the payload, or read `Data` for the original bytes. [Redis Pub/Sub](https://redis.io/docs/latest/develop/pubsub/)

```go
sub, err := pool.GetPubSubWithCtx(ctx)
if err != nil {
	log.Print(err)
	return
}
defer sub.Close()

if err := sub.Subscribe("orders"); err != nil {
	log.Print(err)
	return
}
for {
	event, err := sub.Receive()
	if err != nil {
		log.Print(err)
		return
	}
	switch event := event.(type) {
	case redix.PubSubMsg:
		payload, err := event.Get[string]()
		if err != nil {
			log.Print(err)
			return
		}
		fmt.Println(event.Channel, payload)
	case redix.Subscribe:
		fmt.Println(event.PubSubKind(), event.Channel)
	case redix.PubSubPong:
		fmt.Println(event.Data)
	}
}
```

For sharded Pub/Sub, use `SSubscribe` and `SUnsubscribe`, and publish with `Cmd("SPUBLISH", channel, payload)` on a separate query connection. In a cluster, call `SSubscribe` first on a fresh subscription connection to route it by channel slot. Pass channels from one slot per call and use separate connections for channels served by different nodes. [Redis sharded Pub/Sub](https://redis.io/docs/latest/develop/pubsub/#sharded-pubsub)

## Lua scripts

```go
script := redix.NewScript(1, "return {KEYS[1], tonumber(ARGV[1])}")
conn := pool.GetCmd()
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

`Eval` returns the same `BaseRes` as `Cmd`. It tries `EVALSHA` first and runs `EVAL` when Redis returns `NOSCRIPT`. To queue a script in a pipeline, use `script.Send(conn, args...)` and decode the reply with `conn.Receive()`. [EVALSHA](https://redis.io/docs/latest/commands/evalsha/) · [EVAL](https://redis.io/docs/latest/commands/eval/)

## Streams

```go
stream, err := pool.GetStreamWithCtx(ctx)
if err != nil {
	log.Print(err)
	return
}
defer stream.Close()

batches, err := stream.Read(10, time.Second,
	redix.StreamCursor{Key: "orders", ID: "0"},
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

`Read` and `ReadGroup` return a nil slice when the server returns no entries. Use `GetStreamWithCtx(ctx)` to set the context for stream commands. A blocking read occupies its connection until it returns. For a consumer group, use cursor ID `>` to read new entries and call `Ack` after processing them. In a cluster, streams read together must share a slot. [XREAD](https://redis.io/docs/latest/commands/xread/) · [XREADGROUP](https://redis.io/docs/latest/commands/xreadgroup/)

Use `message.GetField[int64]("user_id")` to decode the first field with that name. A missing or null field returns the zero value, `false`, and a nil error.

- Use `Pending(key, group)` for a summary and `PendingEntries(key, group, start, end, count, minIdle, consumer)` for individual entries. Use `"-"` and `"+"` for the full ID range, and pass `0` and `""` to omit idle and consumer filters. [XPENDING](https://redis.io/docs/latest/commands/xpending/)
- Use `AutoClaim` to take ownership of idle messages or `AutoClaimIds` to retrieve IDs without increasing delivery counts. Start at `"0-0"` and use `NextId` to continue until it returns `"0-0"`. `DeletedIds` contains IDs removed from the pending list by the server. [XAUTOCLAIM](https://redis.io/docs/latest/commands/xautoclaim/)
- Use `Info(key)`, `Groups(key)`, and `Consumers(key, group)` for stream and consumer metadata. Optional pointer fields are nil when their values are unavailable. [XINFO STREAM](https://redis.io/docs/latest/commands/xinfo-stream/) · [XINFO GROUPS](https://redis.io/docs/latest/commands/xinfo-groups/) · [XINFO CONSUMERS](https://redis.io/docs/latest/commands/xinfo-consumers/)

## Cluster

```go
cluster, err := redix.DialCluster([]string{"127.0.0.1:7000", "127.0.0.1:7001"})
if err != nil {
	log.Print(err)
	return
}
defer cluster.Close()

conn := cluster.GetCmd()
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

Run `go test -race ./...` with `redis-server` available. Integration tests live in `test`, the white-box suite lives in `test/redix`, and the mock Redis server and its RESP codecs live in `test/redisfixture`. `TestWhitebox` compiles `test/redix` alongside the production package using a Go overlay. Run the PING benchmark with `go test -v ./test -run '^TestWhitebox$' -whitebox.bench '^BenchmarkDoPing$'`.

The data type, Stream, and Pub/Sub integration tests connect to Redis or Valkey at `127.0.0.1:6379` and require RESP3 support. Set `REDIGOX_TEST_USERNAME` and `REDIGOX_TEST_PASSWORD` for the `go test ./test` process. The tests skip if both variables are unset and delete any keys they create. [Test source](test)

## Contributing

See [CONTRIBUTING.md](.github/CONTRIBUTING.md).

## License

redigo-ext is licensed under the [Apache License, Version 2.0](LICENSE). See [LICENSES](LICENSES) for third-party license notices.
