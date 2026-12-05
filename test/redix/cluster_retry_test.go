//go:build redix_whitebox

package redix

import (
	"net"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lee-ext/redigo-ext/test/redisfixture"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRetryConnAsk(t *testing.T) {
	var s *redisfixture.MockServer
	var asking int32

	// test a newRetryConn that receves an ASK error, but that redirects
	// to the same address (only to validate that ASKING is properly
	// sent first).
	s = redisfixture.StartMockServer(t, func(cmd string, args ...string) any {
		switch cmd {
		case "CLUSTER":
			addr, port, _ := net.SplitHostPort(s.Addr)
			nPort, _ := strconv.Atoi(port)
			// reply that all slots are served by this server
			return redisfixture.Array{
				0: redisfixture.Array{0: int64(0), 1: int64(HashSlots - 1), 2: redisfixture.Array{0: addr, 1: int64(nPort)}},
			}

		case "GET":
			// if asking wasn't sent first, reply with ASK for slot 1234 to
			// the same current address.
			if atomic.LoadInt32(&asking) == 0 {
				return redisfixture.Error("ASK 1234 " + s.Addr)
			}

			// if asking was sent, reply with OK
			return "ok"

		case "ASKING":
			// record that ASKING was sent
			atomic.AddInt32(&asking, 1)
			return nil
		}

		return redisfixture.Error("unexpected command " + cmd)
	})
	defer s.Close()

	c := &Cluster{
		StartupNodes: []string{s.Addr},
	}
	defer func() { _ = c.Close() }()
	require.NoError(t, c.Refresh(), "Refresh")

	conn := c.GetCmd().conn
	defer func() { _ = conn.Close() }()

	_, err := conn.Do("GET", "x")
	if assert.Error(t, err, "GET without retry") {
		re := parseRedir(err)
		if assert.NotNil(t, re, "parseRedir") {
			assert.Equal(t, "ASK", re.Type, "ASK")
		}
	}

	query := c.GetCmd()
	defer query.Close()
	value, present, err := query.Cmd("GET", "x").Get[string]()
	require.NoError(t, err)
	require.True(t, present)
	require.Equal(t, "ok", value)
}

func TestRetryConnAskDistinctServers(t *testing.T) {
	var s1, s2 *redisfixture.MockServer
	var asking int32

	// all slots are served by server s1, but simulate a migration on a slot
	// and reply with ASK to s2, and make sure that s2 received the ASKING
	// and subsequent command.
	s1 = redisfixture.StartMockServer(t, func(cmd string, args ...string) any {
		switch cmd {
		case "CLUSTER":
			addr, port, _ := net.SplitHostPort(s1.Addr)
			nPort, _ := strconv.Atoi(port)
			// reply that all slots are served by this server
			return redisfixture.Array{
				0: redisfixture.Array{0: int64(0), 1: int64(HashSlots - 1), 2: redisfixture.Array{0: addr, 1: int64(nPort)}},
			}
		case "GET":
			// reply with ASK redirection
			return redisfixture.Error("ASK 1234 " + s2.Addr)
		}
		return redisfixture.Error("unexpected command " + cmd)
	})
	defer s1.Close()

	s2 = redisfixture.StartMockServer(t, func(cmd string, args ...string) any {
		switch cmd {
		case "GET":
			return "ok"
		case "ASKING":
			// record that ASKING was sent
			atomic.AddInt32(&asking, 1)
			return nil
		}
		return redisfixture.Error("unexpected command " + cmd)
	})
	defer s2.Close()

	c := &Cluster{
		StartupNodes: []string{s1.Addr},
	}
	defer func() { _ = c.Close() }()
	require.NoError(t, c.Refresh(), "Refresh")

	conn := c.GetCmd().conn
	defer func() { _ = conn.Close() }()

	rc, err := newRetryConn(conn, 3, time.Second)
	require.NoError(t, err, "newRetryConn")
	v, err := rc.Do("GET", "x")
	if assert.NoError(t, err, "GET with retry") {
		assert.Equal(t, []byte("ok"), testReplyValue(v), "expected result")
		assert.Equal(t, int32(1), atomic.LoadInt32(&asking))
	}
}

func TestRetryConnTryAgain(t *testing.T) {
	var s *redisfixture.MockServer
	var tryagain int32

	s = redisfixture.StartMockServer(t, func(cmd string, args ...string) any {
		switch cmd {
		case "CLUSTER":
			addr, port, _ := net.SplitHostPort(s.Addr)
			nPort, _ := strconv.Atoi(port)
			return redisfixture.Array{
				0: redisfixture.Array{0: int64(0), 1: int64(16383), 2: redisfixture.Array{0: addr, 1: int64(nPort)}},
			}
		case "GET":
			if atomic.LoadInt32(&tryagain) < 2 {
				atomic.AddInt32(&tryagain, 1)
				return redisfixture.Error("TRYAGAIN")
			}
			return "ok"
		}
		return redisfixture.Error("unexpected command " + cmd)
	})
	defer s.Close()

	c := &Cluster{
		StartupNodes: []string{s.Addr},
	}
	defer func() { _ = c.Close() }()
	require.NoError(t, c.Refresh(), "Refresh")

	conn := c.GetCmd().conn
	defer func() { _ = conn.Close() }()

	_, err := conn.Do("GET", "x")
	if assert.Error(t, err, "GET without retry") {
		assert.True(t, isTryAgain(err), "isTryAgain")
	}

	rc, err := newRetryConn(conn, 3, 1*time.Millisecond)
	require.NoError(t, err, "newRetryConn")
	v, err := rc.Do("GET", "x")
	if assert.NoError(t, err, "GET with retry") {
		assert.Equal(t, []byte("ok"), testReplyValue(v), "expected result")
	}
}

func testRetryConnTooManyAttempts(t *testing.T, ports []string) {
	c := &Cluster{
		StartupNodes: ports,
		DialOptions:  []DialOption{DialConnectTimeout(2 * time.Second)},
	}
	defer func() { _ = c.Close() }()

	require.NoError(t, c.Refresh(), "Refresh")

	// create a connection and bind to key "a"
	conn := c.GetCmd().conn
	defer func() { _ = conn.Close() }()
	require.NoError(t, conn.(*clusterConn).bindKeys("a"), "Bind")

	// wrap it in a newRetryConn with a single attempt allowed
	rc, err := newRetryConn(conn, 1, 100*time.Millisecond)
	require.NoError(t, err, "newRetryConn")

	_, err = rc.Do("SET", "b", "x")
	if assert.Error(t, err, "SET b") {
		assert.Contains(t, err.Error(), "too many attempts")
	}
}

func testRetryConnMoved(t *testing.T, ports []string) {
	c := &Cluster{
		StartupNodes: ports,
		DialOptions:  []DialOption{DialConnectTimeout(2 * time.Second)},
	}
	defer func() { _ = c.Close() }()

	require.NoError(t, c.Refresh(), "Refresh")

	// create a connection and bind to key "a"
	conn := c.GetCmd().conn
	defer func() { _ = conn.Close() }()
	require.NoError(t, conn.(*clusterConn).bindKeys("a"), "Bind")

	// cluster's mapping for "a" should be 15495, "b" is 3300, check that
	// the MOVED did update the mapping of "b", and did not touch "a"
	c.mu.Lock()
	addrA := c.mapping[15495]
	addrB := c.mapping[3300]
	c.mapping[3300] = []string{"x"}
	c.mu.Unlock()

	// set key "b", which is on a different node (generates a MOVED) - this is NOT a newRetryConn
	_, err := conn.Do("SET", "b", "x")
	if assert.Error(t, err, "SET b") {
		re := parseRedir(err)
		if assert.NotNil(t, re, "parseRedir") {
			assert.Equal(t, "MOVED", re.Type, "Redir type")
		}
	}

	// cluster updated its mapping even though it did not follow the redirection
	c.mu.Lock()
	assert.Equal(t, addrA, c.mapping[15495], "Addr A")
	assert.Equal(t, addrB, c.mapping[3300], "Sentinel value B")
	c.mapping[3300] = []string{"x"}
	c.mu.Unlock()

	// now wrap it in a newRetryConn
	rc, err := newRetryConn(conn, 3, 100*time.Millisecond)
	require.NoError(t, err, "newRetryConn")

	_, err = rc.Do("SET", "b", "x")
	assert.NoError(t, err, "SET b")

	// the cluster should've updated its mapping
	c.mu.Lock()
	assert.Equal(t, addrA, c.mapping[15495], "Addr A")
	assert.Equal(t, addrB, c.mapping[3300], "Addr B")
	c.mu.Unlock()

	reply, err := rc.Do("GET", "b")
	require.NoError(t, err, "GET b")
	v, err := stringReply(reply)
	if assert.NoError(t, err, "GET b") {
		assert.Equal(t, "x", v, "GET value")
	}
}

func testRetryConnTriggerRefreshes(t *testing.T, ports []string) {
	var count int64
	done := make(chan bool, 1)
	c := &Cluster{
		StartupNodes: []string{ports[0]},
		DialOptions:  []DialOption{DialConnectTimeout(2 * time.Second)},
		CreatePool:   createPool,
		LayoutRefresh: func(old, new [HashSlots][]string) {
			atomic.AddInt64(&count, 1)
			select {
			case done <- true:
			default:
			}
		},
	}
	defer func() { _ = c.Close() }()

	conn := c.GetCmd().conn
	conn, _ = newRetryConn(conn, 3, 100*time.Millisecond)
	defer func() { _ = conn.Close() }()

	// set keys from different slots served by different servers
	// (a=15495, b=3300, abc=7638).
	_, err := conn.Do("SET", "a", 1)
	assert.NoError(t, err, "SET a")
	_, err = conn.Do("SET", "b", 2)
	assert.NoError(t, err, "SET b")
	_, err = conn.Do("SET", "abc", 3)
	assert.NoError(t, err, "SET abc")
	_, err = conn.Do("INCR", "a")
	assert.NoError(t, err, "INCR a")
	_, err = conn.Do("INCR", "b")
	assert.NoError(t, err, "INCR b")
	_, err = conn.Do("INCR", "abc")
	assert.NoError(t, err, "INCR abc")

	reply, err := conn.Do("GET", "a")
	require.NoError(t, err, "GET a")
	v, err := int64Reply(reply)
	if assert.NoError(t, err, "GET a") {
		assert.Equal(t, int64(2), v)
	}
	reply, err = conn.Do("GET", "b")
	require.NoError(t, err, "GET b")
	v, err = int64Reply(reply)
	if assert.NoError(t, err, "GET b") {
		assert.Equal(t, int64(3), v)
	}
	reply, err = conn.Do("GET", "abc")
	require.NoError(t, err, "GET abc")
	v, err = int64Reply(reply)
	if assert.NoError(t, err, "GET abc") {
		assert.Equal(t, int64(4), v)
	}
	// return the conn to the pool
	assert.NoError(t, conn.Close(), "Close conn")

	waitForClusterRefresh(c, nil)
	<-done
	// only the first command triggered a refresh, the rest were all known
	assert.Equal(t, 1, int(atomic.LoadInt64(&count)))

	stats := c.Stats()
	assert.Len(t, stats, 3)
	var inuse, idle int
	for _, st := range stats {
		inuse += st.ActiveCount - st.IdleCount
		idle += st.IdleCount
	}
	assert.Equal(t, 0, inuse, "connections in use")
	assert.Equal(t, len(ports), idle, "idle connections in pools")

	// verify the connections count from the servers
	var clients int
	for addr := range stats {
		conn, err := c.getConnForAddr(baseCtx(), addr, false)
		require.NoError(t, err)
		reply, err := conn.Do("CLIENT", "LIST", "TYPE", "normal")
		closeErr := conn.Close()
		require.NoError(t, err)
		require.NoError(t, closeErr)
		s, err := stringReply(reply)
		require.NoError(t, err)
		clients += strings.Count(s, "\n")
	}
	assert.Equal(t, idle, clients, "server-reported clients count")
}
