# redigo-ext

Go 1.27+ Redis and Valkey client for standalone and cluster deployments. The module is `github.com/lee-ext/redigo-ext`, and applications import `github.com/lee-ext/redigo-ext/redix`.

## Connections and commands

- Use `redix.DialPool("tcp", addr, opts...)` for standalone pooling and `redix.DialCluster(addrs, opts...)` for a cluster. `redix.Dial` returns a direct `CmdConn`.
- Connections default to RESP2. Use `redix.DialProtocol(redix.RESP3)` to negotiate RESP3.
- Share the pool or cluster across goroutines. Borrow with `GetCmd()`, `GetPubSub()`, or `GetStream()` and call `Close()` when done.
- Common commands on `CmdConn` return command builders. For example, `conn.Set(key, value).NX().PX(10_000).Exec()` returns an `ExecRes` with `Get`. Use `Cmd(...)` for the full `BaseRes` conversion API. Bind a context with `GetCmdWithCtx(ctx)` when acquiring a connection.
- `conn.Cmd("GET", key).Get[string]()` returns `(value, present, err)`. Check `present` for a null reply. Use `conn.Cmd(...).Err()` for writes, `MGet[T]()` for arrays of values, and `GetT2` through `GetT8` for tuples. Use `MGetTN` for nested rows and `MGetTNFlat` for flat rows, with `N` from 2 through 8. Use `GetMap` for RESP3 maps or nested pairs and `GetMapFlat` for flat arrays of alternating keys and values such as RESP2 `HGETALL`.
- For pipelines, call `Send` per command, then `Flush`, then `Receive` once per command in order. For Lua, create a script with `NewScript` and call `conn.Eval(script, keysAndArgs...)`.
- Cluster connections pin to one node after binding. Use `conn.Bind(keys...)` before a pipeline or transaction when the keys determine the node. Multi-key commands require keys in the same slot.

## Pub/Sub and Streams

- Publish with `Cmd("PUBLISH", channel, payload)` on a separate query connection. Use `GetPubSubWithCtx(ctx)` for cancellation. After subscribing, use `Receive()` and switch on `PubSubMsg`, `Subscribe`, or `PubSubPong`. Convert message payloads with `msg.Get[T]()`.
- Use `Read(count, block, cursors...)` or `ReadGroup(group, consumer, count, block, cursors...)`. Use `GetStreamWithCtx(ctx)` for cancellation. A cursor is a `StreamCursor{Key, ID}`. Zero count uses the server default, and zero block skips waiting. Decode fields with `msg.GetField[T](name)` and acknowledge group messages with `Ack` after processing.
- Use `Pending` and `PendingEntries` to inspect pending messages, `AutoClaim` and `AutoClaimIds` to recover them, and `Info`, `Groups`, and `Consumers` for stream metadata.

See [README.md](README.md) for examples and [ROADMAP.md](ROADMAP.md) for pending work. Run local tests in Docker with Valkey. Make `valkey-server` available as `redis-server` for the test fixtures and run `go test -race ./...`.
