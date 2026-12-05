package redix

import (
	"context"
	"errors"
	"strings"
	"time"
)

// QueryConn adds typed queries and pipelines to a single connection.
// Use PubSubConn for subscription and unsubscription commands.
type QueryConn struct {
	c connWithContext
}

// Close closes or returns the underlying connection. A pooled connection
// may flush buffered commands and drain their replies before it is returned.
// Errors are reported through the handler configured by SetErrorHandler.
func (q QueryConn) Close() {
	closeConn(q.c)
}

// Err reports why the underlying connection is unusable, or nil if it is healthy.
func (q QueryConn) Err() error {
	if q.c == nil {
		return errNoConn
	}
	return q.c.Err()
}

var errPubSubCommand = errors.New("redix: use PubSubConn for subscription commands")

func (q QueryConn) checkCommand(command string) error {
	if q.c == nil {
		return errNoConn
	}
	// One subscription command can produce multiple replies and misalign the pipeline.
	switch strings.ToUpper(command) {
	case "SUBSCRIBE", "PSUBSCRIBE", "SSUBSCRIBE", "UNSUBSCRIBE", "PUNSUBSCRIBE", "SUNSUBSCRIBE":
		return errPubSubCommand
	}
	return nil
}

// Cmd executes the command and returns its reply for typed queries.
// A cluster connection follows redirects while establishing its initial binding.
func (q QueryConn) Cmd(command string, args ...any) Result {
	if err := q.checkCommand(command); err != nil {
		return Result{err: err}
	}
	if c, ok := q.c.(*clusterConn); ok && c.unbound() {
		retry := retryConn{c: c, maxAttempts: 4, tryAgainDelay: 25 * time.Millisecond}
		return receivedResult(retry.do(command, args...))
	}
	return receivedResult(q.c.Do(command, args...))
}

// CmdWithCtx executes the command with cancellation.
func (q QueryConn) CmdWithCtx(ctx context.Context, command string, args ...any) Result {
	if err := q.checkCommand(command); err != nil {
		return Result{err: err}
	}
	if err := ctx.Err(); err != nil {
		return Result{err: err}
	}
	return receivedResult(q.c.DoContext(ctx, command, args...))
}

var errNotClusterConn = errors.New("redix: not a cluster connection")

// Bind selects the cluster node for keys in a pipeline or transaction.
func (q QueryConn) Bind(keys ...string) error {
	if c, ok := q.c.(*clusterConn); ok {
		return c.bindKeys(keys...)
	}
	return errNotClusterConn
}

// ReadOnly opts into reading from a replica before binding a cluster connection.
func (q QueryConn) ReadOnly() error {
	if c, ok := q.c.(*clusterConn); ok {
		return c.setReadOnly()
	}
	return errNotClusterConn
}

// Send writes a command to the connection's output buffer.
func (q QueryConn) Send(command string, args ...any) error {
	if err := q.checkCommand(command); err != nil {
		return err
	}
	return q.c.Send(command, args...)
}

// Flush sends buffered commands to the server.
func (q QueryConn) Flush() error {
	if q.c == nil {
		return errNoConn
	}
	return q.c.Flush()
}

// Receive reads the next reply and returns it for typed decoding.
func (q QueryConn) Receive() Result {
	if q.c == nil {
		return Result{err: errNoConn}
	}
	return receivedResult(q.c.Receive())
}

// ReceiveWithCtx reads the next reply with cancellation.
func (q QueryConn) ReceiveWithCtx(ctx context.Context) Result {
	if q.c == nil {
		return Result{err: errNoConn}
	}
	if err := ctx.Err(); err != nil {
		return Result{err: err}
	}
	return receivedResult(q.c.ReceiveContext(ctx))
}
