package redigox

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"
	"sync"
	"time"
)

var _ ConnWithTimeout = (*ClusterConn)(nil)
var _ ConnWithContext = (*ClusterConn)(nil)

// ClusterConn pins commands to one cluster node. Bind can select the node
// explicitly before the first command. Close releases the connection.
type ClusterConn struct {
	cluster   *Cluster // immutable
	forceDial bool     // immutable

	// redigo allows concurrent reader and writer (conn.Receive and
	// conn.Send/conn.Flush), a mutex is needed to protect concurrent accesses.
	mu        sync.Mutex
	readOnly  bool
	boundAddr string
	err       error
	rc        Conn
}

// RedirError is a cluster redirection error. It indicates that the redis node
// returned either a MOVED or an ASK error, as specified by the Type field.
type RedirError struct {
	// Type indicates if the redirection is a MOVED or an ASK.
	Type string
	// NewSlot is the slot number of the redirection.
	NewSlot int
	// Addr is the node address to redirect to.
	Addr string

	raw string
}

// Error returns the error message of a RedirError. This is the message as
// received from redis.
func (e *RedirError) Error() string {
	return e.raw
}

func isRedisErr(err error, typ string) bool {
	var re Error
	if !errors.As(err, &re) {
		return false
	}
	parts := strings.Fields(re.Error())
	return len(parts) > 0 && parts[0] == typ
}

// IsTryAgain returns true if the error is a redis cluster error of type
// TRYAGAIN, meaning that the command is valid, but the cluster is in an
// unstable state and it can't complete the request at the moment.
func IsTryAgain(err error) bool {
	return isRedisErr(err, "TRYAGAIN")
}

// IsCrossSlot returns true if the error is a redis cluster error of type
// CROSSSLOT, meaning that a command was sent with keys from different slots.
func IsCrossSlot(err error) bool {
	return isRedisErr(err, "CROSSSLOT")
}

// ParseRedir parses err into a RedirError. If err is not a MOVED or ASK error
// or if it is nil, it returns nil.
func ParseRedir(err error) *RedirError {
	var re Error
	if !errors.As(err, &re) {
		return nil
	}
	parts := strings.Fields(re.Error())
	if len(parts) != 3 || (parts[0] != "MOVED" && parts[0] != "ASK") {
		return nil
	}
	slot, err := strconv.Atoi(parts[1])
	if err != nil || slot < 0 || slot >= HashSlots {
		return nil
	}
	return &RedirError{
		Type:    parts[0],
		NewSlot: slot,
		Addr:    parts[2],
		raw:     re.Error(),
	}
}

// binds the connection to a specific node, the one holding the slot or a
// random node if slot is -1, iff the connection is not broken and is not
// already bound. It returns the redis conn, true if it successfully bound to
// this slot, or any error.
func (c *ClusterConn) bind(slot int) (Conn, bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.err != nil || c.rc != nil {
		return c.rc, false, c.err
	}
	conn, addr, err := c.cluster.getConn(slot, c.forceDial, c.readOnly)
	if err != nil {
		return nil, false, err
	}
	c.rc, c.boundAddr = conn, addr
	return conn, true, nil
}

func cmdSlot(cmd string, args []any) int {
	switch strings.ToUpper(cmd) {
	case "EVAL", "EVALSHA", "EVAL_RO", "EVALSHA_RO":
		if len(args) < 3 || !scriptHasKeys(args[1]) {
			return -1
		}
		args = args[2:]
	case "XGROUP":
		if len(args) < 2 {
			break
		}
		switch subcommand, _ := args[0].(string); strings.ToUpper(subcommand) {
		case "CREATE", "CREATECONSUMER", "DELCONSUMER", "DESTROY", "SETID":
			args = args[1:]
		}
	}
	if len(args) == 0 {
		return -1
	}
	switch key := args[0].(type) {
	case string:
		return Slot(key)
	case []byte:
		return Slot(string(key))
	default:
		return -1
	}
}

func scriptHasKeys(count any) bool {
	switch value := count.(type) {
	case int:
		return value > 0
	case int64:
		return value > 0
	case []byte:
		count = string(value)
	}
	n, err := strconv.ParseInt(fmt.Sprint(count), 10, 64)
	return err == nil && n > 0
}

// Bind binds the connection to the cluster node corresponding to the slot of
// the provided keys. If the keys don't belong to the same slot, an error is
// returned and the connection is not bound.  If the connection is already
// bound, an error is returned.  If no key is provided, it binds to a random
// node.
func (c *ClusterConn) Bind(keys ...string) error {
	slot := -1
	for _, k := range keys {
		ks := Slot(k)
		if slot != -1 && ks != slot {
			return errors.New("redigox: cluster keys do not belong to the same slot")
		}
		slot = ks
	}

	_, ok, err := c.bind(slot)
	if err != nil {
		return err
	}
	if !ok {
		// was already bound
		return errors.New("redigox: cluster connection already bound to a node")
	}
	return nil
}

// ReadOnly marks the connection as read-only, meaning that when it is bound to
// a cluster node, it will attempt to connect to a replica instead of the
// master and will automatically emit a READONLY command so that the replica
// agrees to serve read commands. Be aware that reading from a replica may
// return stale data. Sending write commands on a read-only connection will
// fail with a MOVED error.  See http://redis.io/commands/readonly for more
// details.
//
// If the connection is already bound to a node, either via a call to Do, Send,
// Receive or Bind, ReadOnly returns an error.
func (c *ClusterConn) ReadOnly() error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.err != nil {
		return c.err
	}
	if c.rc != nil {
		// was already bound
		return errors.New("redigox: cluster connection already bound to a node")
	}
	c.readOnly = true
	return nil
}

// Do sends a command to the server and returns the received reply.  If the
// connection is not yet bound to a cluster node, it will be after this call,
// based on the rules documented in the Conn type.
func (c *ClusterConn) Do(cmd string, args ...any) (any, error) {
	return c.DoWithTimeout(-1, cmd, args...)
}

// DoContext executes a command on the bound connection with cancellation.
func (c *ClusterConn) DoContext(ctx context.Context, cmd string, args ...any) (any, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return c.doContext(ctx, cmdSlot(cmd, args), cmd, args...)
}

func (c *ClusterConn) doContext(ctx context.Context, slot int, cmd string, args ...any) (any, error) {
	rc, err := c.bindCommand(slot, cmd, args)
	if rc == nil || err != nil {
		return nil, err
	}
	reply, err := DoContext(rc, ctx, cmd, args...)
	c.observeMove(err)
	return reply, err
}

// DoWithTimeout sends a command to the server and returns the received reply.
// If the connection is not yet bound to a cluster node, it will be after this
// call, based on the rules documented in the Conn type.
//
// The timeout overrides the read timeout set when dialing the connection (in
// the DialOptions of the Cluster).
func (c *ClusterConn) DoWithTimeout(timeout time.Duration, cmd string, args ...any) (v any, err error) {
	rc, err := c.bindCommand(cmdSlot(cmd, args), cmd, args)
	if rc == nil || err != nil {
		return nil, err
	}
	if timeout < 0 {
		v, err = rc.Do(cmd, args...)
	} else if rcwt, ok := rc.(ConnWithTimeout); ok {
		v, err = rcwt.DoWithTimeout(timeout, cmd, args...)
	} else {
		return nil, errors.New("redigox: cluster connection does not support ConnWithTimeout")
	}
	c.observeMove(err)
	return v, err
}

func (c *ClusterConn) bindCommand(slot int, cmd string, args []any) (Conn, error) {
	// The blank command is a special Redigo command that flushes the
	// output buffer and receives all pending replies. This is used, for example,
	// when returning a Redis connection back to the pool. If we receive the
	// blank command, don't bind to a random node if this connection is not bound
	// yet.
	if cmd == "" && len(args) == 0 {
		c.mu.Lock()
		rc, err := c.rc, c.err
		c.mu.Unlock()
		return rc, err
	}

	rc, _, err := c.bind(slot)
	return rc, err
}

// Send writes the command to the client's output buffer. If the connection is
// not yet bound to a cluster node, it will be after this call, based on the
// rules documented in the Conn type.
func (c *ClusterConn) Send(cmd string, args ...any) error {
	rc, _, err := c.bind(cmdSlot(cmd, args))
	if err != nil {
		return err
	}
	return rc.Send(cmd, args...)
}

// Receive receives a single reply from the server. If the connection is not
// yet bound to a cluster node, it will be after this call, based on the rules
// documented in the Conn type.
func (c *ClusterConn) Receive() (any, error) {
	return c.ReceiveWithTimeout(-1)
}

// ReceiveContext receives one reply from the bound connection with cancellation.
func (c *ClusterConn) ReceiveContext(ctx context.Context) (any, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	rc, _, err := c.bind(-1)
	if err != nil {
		return nil, err
	}
	reply, err := ReceiveContext(rc, ctx)
	c.observeMove(err)
	return reply, err
}

// ReceiveWithTimeout receives a single reply from the Redis server.  If the
// connection is not yet bound to a cluster node, it will be after this call,
// based on the rules documented in the Conn type.
//
// The timeout overrides the read timeout set when dialing the connection (in
// the DialOptions of the Cluster).
func (c *ClusterConn) ReceiveWithTimeout(timeout time.Duration) (v any, err error) {
	rc, _, err := c.bind(-1)
	if err != nil {
		return nil, err
	}
	if timeout < 0 {
		v, err = rc.Receive()
	} else if rcwt, ok := rc.(ConnWithTimeout); ok {
		v, err = rcwt.ReceiveWithTimeout(timeout)
	} else {
		return nil, errors.New("redigox: cluster connection does not support ConnWithTimeout")
	}
	c.observeMove(err)
	return v, err
}

func (c *ClusterConn) observeMove(err error) {
	if redirect := ParseRedir(err); redirect != nil && redirect.Type == "MOVED" {
		c.mu.Lock()
		redirect.Addr = redirectAddress(redirect.Addr, c.boundAddr)
		c.mu.Unlock()
		c.cluster.needsRefresh(redirect)
	}
}

func redirectAddress(addr, source string) string {
	host, port, err := net.SplitHostPort(addr)
	if err == nil && host == "" {
		if sourceHost, _, err := net.SplitHostPort(source); err == nil {
			return net.JoinHostPort(sourceHost, port)
		}
	}
	return addr
}

// Flush flushes the output buffer to the server.
func (c *ClusterConn) Flush() error {
	c.mu.Lock()
	err := c.err
	if err == nil && c.rc != nil {
		err = c.rc.Flush()
	}
	c.mu.Unlock()
	return err
}

// Err returns a non-nil value if the connection is broken. Applications
// should close broken connections.
func (c *ClusterConn) Err() error {
	c.mu.Lock()
	err := c.err
	if err == nil && c.rc != nil {
		err = c.rc.Err()
	}
	c.mu.Unlock()
	return err
}

// Close closes the connection.
func (c *ClusterConn) Close() error {
	c.mu.Lock()
	err := c.err
	if err == nil {
		c.err = errors.New("redigox: cluster closed")
		err = c.closeLocked()
	}
	c.mu.Unlock()
	return err
}

func (c *ClusterConn) closeLocked() error {
	if c.rc == nil {
		return nil
	}
	if c.readOnly {
		if _, err := c.rc.Do("READWRITE"); err != nil {
			return errors.Join(err, discardConn(c.rc))
		}
	}
	return c.rc.Close()
}

func discardConn(conn Conn) error {
	if active, ok := conn.(*activeConn); ok {
		pc := active.pc
		if pc == nil {
			return nil
		}
		active.pc = nil
		return active.p.put(pc, true)
	}
	return conn.Close()
}
