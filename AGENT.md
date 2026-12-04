# redigo-ext

Go 1.27+ Redis and Valkey client for standalone and cluster deployments. The fork is `lee-ext/redigo-ext`. Its module is `github.com/gomodule/redigo`, and its import path is `github.com/gomodule/redigo/redigox`. Check the consuming project's `go.mod` for the version or replacement that resolves this fork.

## Connections and commands

- Use `redigox.DialPool("tcp", addr, opts...)` for standalone pooling and `redigox.DialCluster(addrs, opts...)` for a cluster. `redigox.Dial` returns a direct `QueryConn`.
- Share the pool or cluster across goroutines. Borrow with `GetQuery()`, `GetPubSub()`, or `GetStream()` and call `Close()` when done.
- `conn.Cmd("GET", key).Get[string]()` returns `(value, present, err)`. Check `present` for a null reply. Use `conn.Cmd(...).Err()` for writes, `GetSlice[T]()` for arrays with presence flags, `GetMap[K,V]()` for key-value replies, and `GetT2` or related tuple methods for mixed types.
- For pipelines, call `Send` per command, then `Flush`, then `Receive` once per command in order. For Lua, create a script with `NewScript` and call `conn.Eval(script, keysAndArgs...)`.
- Cluster connections pin to one node after binding. Use `conn.Bind(keys...)` before a pipeline or transaction when the keys determine the node. Multi-key commands require keys in the same slot.

## Pub/Sub and Streams

- Publish with `Cmd("PUBLISH", channel, payload)` on a separate query connection. After subscribing, use `Receive()` or `ReceiveWithContext(ctx)` and switch on `PubSubMsg`, `Subscribe`, or `PubSubPong`. Convert message payloads with `msg.Get[T]()`.
- Use `ReadWithContext(ctx, count, block, cursors...)` or `ReadGroupWithContext(ctx, group, consumer, count, block, cursors...)`. A cursor is a `StreamCursor{Key, ID}`. Zero count uses the server default, and zero block skips waiting. Decode fields with `msg.GetField[T](name)` and acknowledge group messages with `Ack` after processing.

See [README.md](README.md) for examples. Run `go test -race ./...` with `redis-server` available.
