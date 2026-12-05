// Copyright 2012, 2014 Gary Burd
//
// Licensed under the Apache License, Version 2.0 (the "License"): you may
// not use this file except in compliance with the License. You may obtain
// a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
// WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
// License for the specific language governing permissions and limitations
// under the License.

package redix

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"slices"
	"strings"
	"sync"
	"time"
)

var nowFunc = time.Now // for testing

// ErrPoolExhausted is returned from a pool connection method (Do, Send,
// Receive, Flush, Err) when the maximum number of database connections in the
// pool has been reached.
var ErrPoolExhausted = errors.New("redix: connection pool exhausted")

var (
	errConnClosed = errors.New("redix: connection closed")
	errPoolClosed = errors.New("redix: get on closed pool")
)

// Pool maintains a pool of connections. Borrow a connection with GetCmd,
// GetPubSub, or GetStream and call Close to return it to the pool.
type Pool struct {
	// dialFn is an internal function for creating and configuring a
	// connection.
	//
	// The connection returned from dialFn must not be in a special state
	// (subscribed to pubsub channel, transaction started, ...).
	dialFn func() (connWithCtx, error)

	// dialContextFn is an internal function for creating and configuring a
	// connection with the given context.
	//
	// The connection returned from dialContextFn must not be in a special state
	// (subscribed to pubsub channel, transaction started, ...).
	dialContextFn func(ctx context.Context) (connWithCtx, error)

	// TestOnBorrow is an optional application supplied function for checking
	// the health of an idle connection before the connection is used again by
	// the application. Argument lastUsed is the time when the connection was returned
	// to the pool. If the function returns an error, then the connection is
	// closed.
	TestOnBorrow func(c CmdConn, lastUsed time.Time) error

	// TestOnBorrowContext is an optional application supplied function
	// for checking the health of an idle connection with the given context
	// before the connection is used again by the application.
	// Argument lastUsed is the time when the connection was returned
	// to the pool. If the function returns an error, then the connection is
	// closed.
	TestOnBorrowContext func(ctx context.Context, c CmdConn, lastUsed time.Time) error

	// Maximum number of idle connections in the pool.
	MaxIdle int

	// Maximum number of connections allocated by the pool at a given time.
	// When zero, there is no limit on the number of connections in the pool.
	MaxActive int

	// Close connections after remaining idle for this duration. If the value
	// is zero, then idle connections are not closed. Applications should set
	// the timeout to a value less than the server's timeout.
	IdleTimeout time.Duration

	// If Wait is true and the pool is at the MaxActive limit, borrowing waits
	// until a connection is available.
	Wait bool

	// Close connections older than this duration. If the value is zero, then
	// the pool does not close connections based on age.
	MaxConnLifetime time.Duration

	mu           sync.Mutex    // mu protects the following fields
	closed       bool          // set to true when the pool is closed.
	active       int           // the number of open connections in the pool
	initOnce     sync.Once     // the init ch once func
	ch           chan struct{} // limits open connections when p.Wait is true
	idle         idleList      // idle connections
	waitCount    int64         // total number of connections waited for.
	waitDuration time.Duration // total time waited for new connections.
}

// DialPool opens a pool and verifies that it can connect to the server.
// The pool keeps up to two idle connections and expires them after one minute.
func DialPool(network, address string, options ...DialOption) (*Pool, error) {
	pool := newDialPool(network, address, options...)
	conn, err := pool.acquire(baseCtx())
	if err == nil {
		err = conn.Close()
	}
	if err != nil {
		_ = pool.Close()
		return nil, err
	}
	return pool, nil
}

func newDialPool(network, address string, options ...DialOption) *Pool {
	options = slices.Clone(options)
	return &Pool{
		MaxIdle:     2,
		IdleTimeout: time.Minute,
		dialContextFn: func(ctx context.Context) (connWithCtx, error) {
			return dialContext(ctx, network, address, options...)
		},
	}
}

// GetCmd borrows a query connection. The application must close it after use.
// If borrowing fails, queries and pipelines return the underlying error.
func (p *Pool) GetCmd() CmdConn {
	conn, _ := p.GetCmdWithCtx(baseCtx())
	return conn
}

// GetPubSub borrows a dedicated subscription connection. Close it after use.
func (p *Pool) GetPubSub() PubSubConn {
	conn, _ := p.GetPubSubWithCtx(baseCtx())
	return conn
}

// GetStream borrows a dedicated stream connection. Close it after use.
func (p *Pool) GetStream() StreamConn {
	conn, _ := p.GetStreamWithCtx(baseCtx())
	return conn
}

func (p *Pool) borrowConn(ctx context.Context) (connWithCtx, error) {
	conn, err := p.acquire(ctx)
	if err == nil {
		err = ctx.Err()
		if err == nil {
			return conn, nil
		}
		closeConn(conn)
	}
	return errorConn{err}, err
}

// GetCmdWithCtx uses ctx to borrow a connection and execute commands on it.
// Close the connection after use.
func (p *Pool) GetCmdWithCtx(ctx context.Context) (CmdConn, error) {
	conn, err := p.borrowConn(ctx)
	if err != nil {
		ctx = baseCtx()
	}
	return CmdConn{conn: conn, ctx: ctx}, err
}

// GetPubSubWithCtx uses ctx to borrow a connection and receive events on it.
// Close the connection after use.
func (p *Pool) GetPubSubWithCtx(ctx context.Context) (PubSubConn, error) {
	conn, err := p.borrowConn(ctx)
	if err != nil {
		ctx = baseCtx()
	}
	return PubSubConn{conn: conn, ctx: ctx}, err
}

// GetStreamWithCtx uses ctx to borrow a connection and execute stream commands on it.
// Close the connection after use.
func (p *Pool) GetStreamWithCtx(ctx context.Context) (StreamConn, error) {
	conn, err := p.borrowConn(ctx)
	if err != nil {
		ctx = baseCtx()
	}
	return StreamConn{conn: conn, ctx: ctx}, err
}

func (p *Pool) acquire(ctx context.Context) (connWithCtx, error) {
	// Wait until there is a vacant connection in the pool.
	waited, err := p.waitVacantConn(ctx)
	if err != nil {
		return nil, err
	}

	p.mu.Lock()

	if waited > 0 {
		p.waitCount++
		p.waitDuration += waited
	}

	// Prune stale connections at the back of the idle list.
	if p.IdleTimeout > 0 {
		n := p.idle.count
		for i := 0; i < n && p.idle.back != nil && p.idle.back.t.Add(p.IdleTimeout).Before(nowFunc()); i++ {
			pc := p.idle.back
			p.idle.popBack()
			p.mu.Unlock()
			reportErr(pc.c.Close())
			p.mu.Lock()
			p.active--
		}
	}

	// Get idle connection from the front of idle list.
	for p.idle.front != nil {
		pc := p.idle.front
		p.idle.popFront()
		p.mu.Unlock()
		if (p.TestOnBorrow == nil || p.TestOnBorrow(CmdConn{conn: pc.c, ctx: baseCtx()}, pc.t) == nil) &&
			(p.TestOnBorrowContext == nil || p.TestOnBorrowContext(ctx, CmdConn{conn: pc.c, ctx: ctx}, pc.t) == nil) &&
			(p.MaxConnLifetime == 0 || nowFunc().Sub(pc.created) < p.MaxConnLifetime) && pc.c.Err() == nil {
			return &activeConn{p: p, pc: pc}, nil
		}
		reportErr(pc.c.Close())
		p.mu.Lock()
		p.active--
	}

	// Check for pool closed before dialing a new connection.
	if p.closed {
		p.mu.Unlock()
		return nil, errPoolClosed
	}

	// Handle limit for p.Wait == false.
	if !p.Wait && p.MaxActive > 0 && p.active >= p.MaxActive {
		p.mu.Unlock()
		return nil, ErrPoolExhausted
	}

	p.active++
	p.mu.Unlock()
	c, err := p.dial(ctx)
	if err != nil {
		p.mu.Lock()
		p.active--
		if p.ch != nil && !p.closed {
			p.ch <- struct{}{}
		}
		p.mu.Unlock()
		return nil, err
	}
	pc := &poolConn{c: c, created: nowFunc()}
	if err := c.Err(); err != nil {
		reportErr(p.put(pc, true))
		return nil, err
	}
	return &activeConn{p: p, pc: pc}, nil
}

// PoolStats contains pool statistics.
type PoolStats struct {
	// ActiveCount is the number of connections in the pool. The count includes
	// idle connections and connections in use.
	ActiveCount int
	// IdleCount is the number of idle connections in the pool.
	IdleCount int

	// WaitCount is the total number of connections waited for.
	// This value is currently not guaranteed to be 100% accurate.
	WaitCount int64

	// WaitDuration is the total time blocked waiting for a new connection.
	// This value is currently not guaranteed to be 100% accurate.
	WaitDuration time.Duration
}

// Stats returns pool's statistics.
// Example usage with metric libraries can be found in the package documentation.
func (p *Pool) Stats() PoolStats {
	p.mu.Lock()
	stats := PoolStats{
		ActiveCount:  p.active,
		IdleCount:    p.idle.count,
		WaitCount:    p.waitCount,
		WaitDuration: p.waitDuration,
	}
	p.mu.Unlock()

	return stats
}

// ActiveCount returns the number of connections in the pool. The count
// includes idle connections and connections in use.
func (p *Pool) ActiveCount() int {
	p.mu.Lock()
	active := p.active
	p.mu.Unlock()
	return active
}

// IdleCount returns the number of idle connections in the pool.
func (p *Pool) IdleCount() int {
	p.mu.Lock()
	idle := p.idle.count
	p.mu.Unlock()
	return idle
}

// Close releases the pool's resources and reports any socket close errors.
func (p *Pool) Close() error {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return nil
	}
	p.closed = true
	p.active -= p.idle.count
	pc := p.idle.front
	p.idle.count = 0
	p.idle.front, p.idle.back = nil, nil
	if p.ch != nil {
		close(p.ch)
	}
	p.mu.Unlock()
	for ; pc != nil; pc = pc.next {
		reportErr(pc.c.Close())
	}
	return nil
}

func (p *Pool) lazyInit() {
	p.initOnce.Do(func() {
		p.mu.Lock()
		defer p.mu.Unlock()
		p.ch = make(chan struct{}, p.MaxActive)
		if p.closed {
			close(p.ch)
		} else {
			for i := 0; i < p.MaxActive; i++ {
				p.ch <- struct{}{}
			}
		}
	})
}

// waitVacantConn waits for a vacant connection in pool if waiting
// is enabled and pool size is limited, otherwise returns instantly.
// If ctx expires before that, an error is returned.
//
// If there were no vacant connection in the pool right away it returns the time spent waiting
// for that connection to appear in the pool.
func (p *Pool) waitVacantConn(ctx context.Context) (waited time.Duration, err error) {
	if !p.Wait || p.MaxActive <= 0 {
		// No wait or no connection limit.
		return 0, nil
	}

	p.lazyInit()

	// wait indicates if we believe it will block so its not 100% accurate
	// however for stats it should be good enough.
	wait := len(p.ch) == 0
	var start time.Time
	if wait {
		start = time.Now()
	}

	select {
	case _, ok := <-p.ch:
		if !ok {
			return 0, errPoolClosed
		}
		// Additionally check that context hasn't expired while we were waiting,
		// because `select` picks a random `case` if several of them are "ready".
		if err := ctx.Err(); err != nil {
			p.mu.Lock()
			if !p.closed {
				p.ch <- struct{}{}
			}
			p.mu.Unlock()
			return 0, err
		}
	case <-ctx.Done():
		return 0, ctx.Err()
	}

	if wait {
		return time.Since(start), nil
	}
	return 0, nil
}

func (p *Pool) dial(ctx context.Context) (connWithCtx, error) {
	if p.dialContextFn != nil {
		return p.dialContextFn(ctx)
	}
	if p.dialFn != nil {
		return p.dialFn()
	}
	return nil, errors.New("redix: must pass Dial or DialContext to pool")
}

func (p *Pool) put(pc *poolConn, forceClose bool) error {
	var err error
	p.mu.Lock()
	if !p.closed && !forceClose {
		pc.t = nowFunc()
		p.idle.pushFront(pc)
		if p.idle.count > p.MaxIdle {
			pc = p.idle.back
			p.idle.popBack()
		} else {
			pc = nil
		}
	}

	if pc != nil {
		p.mu.Unlock()
		err = pc.c.Close()
		p.mu.Lock()
		p.active--
	}

	if p.ch != nil && !p.closed {
		p.ch <- struct{}{}
	}
	p.mu.Unlock()
	return err
}

const (
	connWatchState = 1 << iota
	connMultiState
	connSubscribeState
	connMonitorState
	connShardSubscribeState
)

type cmdInfo struct {
	// Set or Clear these states on connection.
	Set, Clear int
}

var commandInfos = map[string]cmdInfo{
	"WATCH":      {Set: connWatchState},
	"UNWATCH":    {Clear: connWatchState},
	"MULTI":      {Set: connMultiState},
	"EXEC":       {Clear: connWatchState | connMultiState},
	"DISCARD":    {Clear: connWatchState | connMultiState},
	"PSUBSCRIBE": {Set: connSubscribeState},
	"SUBSCRIBE":  {Set: connSubscribeState},
	"SSUBSCRIBE": {Set: connShardSubscribeState},
	"MONITOR":    {Set: connMonitorState},
}

func init() {
	for n, ci := range commandInfos {
		commandInfos[strings.ToLower(n)] = ci
	}
}

func lookupCommandInfo(command string) cmdInfo {
	if ci, ok := commandInfos[command]; ok {
		return ci
	}
	return commandInfos[strings.ToUpper(command)]
}

type activeConn struct {
	p     *Pool
	pc    *poolConn
	state int
}

// discardConn closes a connection without returning it to the idle pool.
func discardConn(conn connWithCtx) error {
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

var resetSentinel = sync.OnceValue(func() []byte {
	token := make([]byte, 64)
	_, _ = rand.Read(token)
	return token
})

func (ac *activeConn) Close() error {
	pc := ac.pc
	if pc == nil {
		return nil
	}
	ac.pc = nil

	err := ac.reset(pc.c)
	closeErr := ac.p.put(pc, err != nil || ac.state != 0 || pc.c.Err() != nil)
	if err == nil {
		return closeErr
	}
	if closeErr == nil || errors.Is(err, closeErr) {
		return err
	}
	return errors.Join(err, closeErr)
}

func (ac *activeConn) reset(conn connWithCtx) error {
	if err := conn.Err(); err != nil {
		return err
	}
	var resetCommand string
	if ac.state&connMultiState != 0 {
		resetCommand = "DISCARD"
		ac.state &^= (connMultiState | connWatchState)
	} else if ac.state&connWatchState != 0 {
		resetCommand = "UNWATCH"
		ac.state &^= connWatchState
	}
	if resetCommand != "" {
		if err := conn.Send(resetCommand); err != nil {
			return err
		}
	}
	if ac.state&connSubscribeState != 0 {
		for _, command := range []string{"UNSUBSCRIBE", "PUNSUBSCRIBE"} {
			if err := conn.Send(command); err != nil {
				return err
			}
		}
	}
	if ac.state&connShardSubscribeState != 0 {
		if err := conn.Send("SUNSUBSCRIBE"); err != nil {
			return err
		}
	}
	const subscriptionStates = connSubscribeState | connShardSubscribeState
	if ac.state&subscriptionStates != 0 {
		// To detect the end of the message stream, ask the server to echo
		// a sentinel value and read until we see that value.
		sentinel := resetSentinel()
		if err := conn.Send("ECHO", sentinel); err != nil {
			return err
		}
		if err := conn.Flush(); err != nil {
			return err
		}
		for {
			p, err := conn.Receive()
			if err != nil {
				return err
			}
			if value, err := p.stringPayload(); err == nil && bytes.Equal(value, sentinel) {
				ac.state &^= subscriptionStates
				break
			}
		}
	}
	// The reset command follows any pending replies left by the borrower.
	reply, err := conn.Do("")
	if err != nil {
		return err
	}
	if resetCommand != "" {
		replies, err := reply.AsArray()
		if err != nil {
			return err
		}
		if last, ok := replies.Get(replies.Len() - 1); ok {
			return last.serverError()
		}
	}
	return nil
}

func (ac *activeConn) Err() error {
	pc := ac.pc
	if pc == nil {
		return errConnClosed
	}
	return pc.c.Err()
}

func (ac *activeConn) DoContext(ctx context.Context, command string, args ...any) (reply Value, err error) {
	pc := ac.pc
	if pc == nil {
		return Value{}, errConnClosed
	}
	ci := lookupCommandInfo(command)
	ac.state = (ac.state | ci.Set) &^ ci.Clear
	return pc.c.DoContext(ctx, command, args...)
}

func (ac *activeConn) Do(command string, args ...any) (reply Value, err error) {
	pc := ac.pc
	if pc == nil {
		return Value{}, errConnClosed
	}
	ci := lookupCommandInfo(command)
	ac.state = (ac.state | ci.Set) &^ ci.Clear
	return pc.c.Do(command, args...)
}

func (ac *activeConn) Send(command string, args ...any) error {
	pc := ac.pc
	if pc == nil {
		return errConnClosed
	}
	ci := lookupCommandInfo(command)
	ac.state = (ac.state | ci.Set) &^ ci.Clear
	return pc.c.Send(command, args...)
}

func (ac *activeConn) Flush() error {
	pc := ac.pc
	if pc == nil {
		return errConnClosed
	}
	return pc.c.Flush()
}

func (ac *activeConn) Receive() (reply Value, err error) {
	pc := ac.pc
	if pc == nil {
		return Value{}, errConnClosed
	}
	return pc.c.Receive()
}

func (ac *activeConn) ReceiveContext(ctx context.Context) (reply Value, err error) {
	pc := ac.pc
	if pc == nil {
		return Value{}, errConnClosed
	}
	return pc.c.ReceiveContext(ctx)
}

type errorConn struct{ err error }

func (ec errorConn) Do(string, ...any) (Value, error) { return Value{}, ec.err }
func (ec errorConn) DoContext(context.Context, string, ...any) (Value, error) {
	return Value{}, ec.err
}
func (ec errorConn) Send(string, ...any) error                     { return ec.err }
func (ec errorConn) Err() error                                    { return ec.err }
func (ec errorConn) Close() error                                  { return nil }
func (ec errorConn) Flush() error                                  { return ec.err }
func (ec errorConn) Receive() (Value, error)                       { return Value{}, ec.err }
func (ec errorConn) ReceiveContext(context.Context) (Value, error) { return Value{}, ec.err }

type idleList struct {
	count       int
	front, back *poolConn
}

type poolConn struct {
	c          connWithCtx
	t          time.Time
	created    time.Time
	next, prev *poolConn
}

func (l *idleList) pushFront(pc *poolConn) {
	pc.next = l.front
	pc.prev = nil
	if l.count == 0 {
		l.back = pc
	} else {
		l.front.prev = pc
	}
	l.front = pc
	l.count++
}

func (l *idleList) popFront() {
	pc := l.front
	l.count--
	if l.count == 0 {
		l.front, l.back = nil, nil
	} else {
		pc.next.prev = nil
		l.front = pc.next
	}
	pc.next, pc.prev = nil, nil
}

func (l *idleList) popBack() {
	pc := l.back
	l.count--
	if l.count == 0 {
		l.front, l.back = nil, nil
	} else {
		pc.prev.next = nil
		l.back = pc.prev
	}
	pc.next, pc.prev = nil, nil
}
