package redix

import (
	"context"
	"errors"
	"strings"
)

// CmdConn adds typed queries and pipelines to a single connection.
// Use PubSubConn for subscription and unsubscription commands.
// Command builders copy variadic argument slices. Keep mutable argument values
// such as []byte stable while Exec is running.
type CmdConn struct {
	conn connWithCtx
	ctx  context.Context
}

// Close closes or returns the underlying connection. A pooled connection
// may flush buffered commands and drain their replies before it is returned.
// Errors are logged through the handler configured by SetErrLog.
func (q CmdConn) Close() {
	closeConn(q.conn)
}

// Err reports why the underlying connection is unusable, or nil if it is healthy.
func (q CmdConn) Err() error {
	if q.conn == nil {
		return errNoConn
	}
	return q.conn.Err()
}

var errPubSubCommand = errors.New("redix: use PubSubConn for subscription commands")

func (q CmdConn) checkCommand(command string) error {
	if q.conn == nil {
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
func (q CmdConn) Cmd(command string, args ...any) BaseRes {
	if err := q.checkCommand(command); err != nil {
		return BaseRes{err: err}
	}
	if q.ctx == nil || q.ctx == baseCtx() {
		if c, ok := q.conn.(*clusterConn); ok {
			return receivedResult(c.doQuery(command, args...))
		}
	}
	return receivedResult(doConn(q.conn, q.ctx, command, args...))
}

var errNotClusterConn = errors.New("redix: not a cluster connection")

// Bind selects the cluster node for keys in a pipeline or transaction.
func (q CmdConn) Bind(keys ...string) error {
	if c, ok := q.conn.(*clusterConn); ok {
		return c.bindKeys(keys...)
	}
	return errNotClusterConn
}

// ReadOnly opts into reading from a replica before binding a cluster connection.
func (q CmdConn) ReadOnly() error {
	if c, ok := q.conn.(*clusterConn); ok {
		return c.setReadOnly()
	}
	return errNotClusterConn
}

// Send writes a command to the connection's output buffer.
func (q CmdConn) Send(command string, args ...any) error {
	if err := q.checkCommand(command); err != nil {
		return err
	}
	return q.conn.Send(command, args...)
}

// Flush sends buffered commands to the server.
func (q CmdConn) Flush() error {
	if q.conn == nil {
		return errNoConn
	}
	return q.conn.Flush()
}

// Receive reads the next reply and returns it for typed decoding.
func (q CmdConn) Receive() BaseRes {
	if q.conn == nil {
		return BaseRes{err: errNoConn}
	}
	return receivedResult(receiveConn(q.conn, q.ctx))
}
