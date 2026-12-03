# redigo-ext

redigo-ext is a Go 1.27+ Redis and Valkey client forked from Redigo. It adds typed command replies through generic query methods and bundles Redis Cluster support in [`redisc`](redisc), based on [mna/redisc v1.4.0](https://github.com/mna/redisc/tree/v1.4.0).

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
	raw, err := redigox.Dial("tcp", "127.0.0.1:6379")
	if err != nil {
		log.Print(err)
		return
	}
	defer raw.Close()

	conn := redigox.WrapConn(raw)
	name, present, err := conn.Cmd("GET", "user:42:name").Query[string]()
	if err != nil {
		log.Print(err)
		return
	}
	if present {
		fmt.Println(name)
	}
}
```

`Query[T]` returns a value and a presence flag. Use `QuerySlice[T]` for lists of values with per-item presence flags, `QueryMap[K, V]` for alternating key-value replies such as `HGETALL`, and the tuple methods for replies with fields of different types.

## Integration tests

The data type integration test connects to Redis or Valkey at `127.0.0.1:6379`. Set `REDIGOX_TEST_USERNAME` and `REDIGOX_TEST_PASSWORD` for the `go test ./test` process. The test skips if both variables are unset and deletes any keys it creates. [Test source](test/data_types_test.go)

## Contributing

See [CONTRIBUTING.md](.github/CONTRIBUTING.md).

## License

Redigo is available under the [Apache License, Version 2.0](LICENSE). The bundled `redisc` code is available under its [BSD 3-Clause license](redisc/LICENSE).
