//go:build redix_whitebox

package redix

import (
	"context"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lee-ext/redigo-ext/test/redisfixture"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestStandaloneRedis(t *testing.T) {
	cmd, port := StartServer(t, nil, "")
	defer cmd.Process.Kill() //nolint:errcheck
	port = ":" + port

	t.Run("refresh", func(t *testing.T) {
		c := &Cluster{
			StartupNodes: []string{port},
		}
		err := c.Refresh()
		if assert.Error(t, err, "Refresh") {
			assert.Contains(t, err.Error(), "redix: cluster all nodes failed")
			assert.Contains(t, err.Error(), "cluster support disabled", "expected redis error message")
		}
	})
}

func TestClusterRedis(t *testing.T) {
	fn, ports := StartCluster(t, nil)
	defer fn()
	for i, p := range ports {
		ports[i] = ":" + p
	}

	t.Run("refresh", func(t *testing.T) { testClusterRefresh(t, ports) })
	t.Run("typed queries", func(t *testing.T) { testClusterQueries(t, ports) })
	t.Run("RESP3", func(t *testing.T) {
		cluster, err := DialCluster(ports, DialProtocol(RESP3), DialReadTimeout(2*time.Second))
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, cluster.Close()) })
		query, err := cluster.GetCmdWithCtx(t.Context())
		require.NoError(t, err)
		t.Cleanup(query.Close)

		const key = "cluster:resp3:hash"
		t.Cleanup(func() {
			_, err := commandOnBorrowed(cluster, "DEL", key)
			require.NoError(t, err)
		})
		require.NoError(t, query.Cmd("HSET", key, "count", 42).Err())
		fields, err := query.Cmd("HGETALL", key).GetMap[string, int64]()
		require.NoError(t, err)
		require.Equal(t, map[string]int64{"count": 42}, fields)
	})
	t.Run("sharded pubsub", func(t *testing.T) { testClusterShardPubSub(t, ports) })
	t.Run("needs refresh", func(t *testing.T) { testClusterNeedsRefresh(t, ports) })
	t.Run("close", func(t *testing.T) { testClusterClose(t, ports) })
	t.Run("closed refresh", func(t *testing.T) { testClusterClosedRefresh(t, ports) })
	t.Run("conn readonly no replica", func(t *testing.T) { testConnReadOnlyNoReplica(t, ports) })
	t.Run("conn bind", func(t *testing.T) { testConnBind(t, ports) })
	t.Run("conn blank do", func(t *testing.T) { testConnBlankDo(t, ports) })
	t.Run("read timeout", func(t *testing.T) { testClusterReadTimeout(t, ports) })
	t.Run("retry conn too many attempts", func(t *testing.T) { testRetryConnTooManyAttempts(t, ports) })
	t.Run("retry conn moved", func(t *testing.T) { testRetryConnMoved(t, ports) })
	t.Run("retry conn trigger refresh", func(t *testing.T) { testRetryConnTriggerRefreshes(t, ports) })
}

func testClusterShardPubSub(t *testing.T, ports []string) {
	cluster, err := DialCluster(ports, DialConnectTimeout(2*time.Second), DialReadTimeout(2*time.Second))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, cluster.Close()) })
	reply, err := commandOnBorrowed(cluster, "COMMAND", "INFO", "SSUBSCRIBE")
	require.NoError(t, err)
	if reply.([]any)[0] == nil {
		t.Skip("server does not support sharded Pub/Sub")
	}

	const first, second = "{shard-events}:orders", "{shard-events}:invoices"
	const payload = "42"
	publish := func(want int64) {
		t.Helper()
		count, err := commandOnBorrowed(cluster, "SPUBLISH", first, payload)
		require.NoError(t, err)
		require.Equal(t, want, count)
	}
	sub := cluster.GetPubSub()
	t.Cleanup(func() {
		if sub.conn != nil {
			sub.Close()
		}
	})
	receive := func(want PubSubEvent) {
		t.Helper()
		event, err := sub.Receive()
		require.NoError(t, err)
		require.Equal(t, want, event)
		require.Equal(t, want.PubSubKind(), event.PubSubKind())
	}
	ack := func(action, channel string, count int) {
		t.Helper()
		receive(Subscribe{Action: action, Channel: channel, Count: count})
	}

	require.NoError(t, sub.SSubscribe(first, second))
	ack("ssubscribe", first, 1)
	ack("ssubscribe", second, 2)
	publish(1)
	receive(PubSubMsg{Channel: first, Data: []byte(payload)})
	require.NoError(t, sub.SUnsubscribe(second))
	ack("sunsubscribe", second, 1)
	require.NoError(t, sub.SUnsubscribe())
	ack("sunsubscribe", first, 0)
	publish(0)

	// Close with live subscriptions and an unread message. The same socket
	// must be usable for ordinary commands when borrowed again.
	require.NoError(t, sub.SSubscribe(first))
	ack("ssubscribe", first, 1)
	require.NoError(t, sub.Subscribe(second))
	ack("subscribe", second, 1)
	publish(1)
	conn := sub.conn.(*clusterConn)
	previous := conn.rc.(*activeConn).pc.c
	sub.Close()
	sub = PubSubConn{}

	query := cluster.GetCmd()
	t.Cleanup(query.Close)
	require.NoError(t, query.Bind(first))
	require.Same(t, previous, query.conn.(*clusterConn).rc.(*activeConn).pc.c)
	pong, _, err := query.Cmd("PING").Get[string]()
	require.NoError(t, err)
	require.Equal(t, "PONG", pong)
	publish(0)
}

func testClusterQueries(t *testing.T, ports []string) {
	cluster, err := DialCluster(ports, DialConnectTimeout(2*time.Second), DialReadTimeout(2*time.Second))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, cluster.Close()) })

	first, second := "{typed-a}:value", "{typed-b}:value"
	require.NotEqual(t, Slot(first), Slot(second))
	for _, key := range []string{first, second} {
		t.Cleanup(func() {
			_, err := commandOnBorrowed(cluster, "DEL", key)
			require.NoError(t, err)
		})
	}
	_, err = commandOnBorrowed(cluster, "SET", first, "hello")
	require.NoError(t, err)
	_, err = commandOnBorrowed(cluster, "SET", second, 42)
	require.NoError(t, err)

	t.Run("typed query", func(t *testing.T) {
		conn := cluster.GetCmd()
		t.Cleanup(conn.Close)
		number, present, err := conn.Cmd("GET", []byte(second)).Get[int64]()
		require.NoError(t, err)
		require.True(t, present)
		require.Equal(t, int64(42), number)
	})

	t.Run("list pop routes by the first key", func(t *testing.T) {
		const ready, retry = "{typed-b}:ready", "{typed-b}:retry"
		t.Cleanup(func() {
			_, err := commandOnBorrowed(cluster, "DEL", ready, retry)
			require.NoError(t, err)
		})
		_, err := commandOnBorrowed(cluster, "RPUSH", retry, "10", "20")
		require.NoError(t, err)

		conn, err := cluster.GetCmdWithCtx(t.Context())
		require.NoError(t, err)
		defer conn.Close()
		row, present, err := conn.LMPop("LEFT", ready, retry).Count(2).Exec().MGet[int64]()
		require.NoError(t, err)
		require.Equal(t, T2[string, []int64]{V0: retry, V1: []int64{10, 20}}, row)
		require.Equal(t, []bool{true, true}, present)
	})

	t.Run("pipeline", func(t *testing.T) {
		conn := cluster.GetCmd()
		t.Cleanup(conn.Close)
		require.NoError(t, conn.Bind(first))
		value, present, err := conn.Cmd("GET", first).Get[string]()
		require.NoError(t, err)
		require.True(t, present)
		require.Equal(t, "hello", value)
		require.NoError(t, conn.Send("GET", first))
		require.NoError(t, conn.Send("MGET", first, "{typed-a}:missing"))
		require.NoError(t, conn.Flush())

		value, present, err = conn.Receive().Get[string]()
		require.NoError(t, err)
		require.True(t, present)
		require.Equal(t, "hello", value)
		values, presentItems, err := conn.Receive().MGet[string]()
		require.NoError(t, err)
		require.Equal(t, []string{"hello", ""}, values)
		require.Equal(t, []bool{true, false}, presentItems)
	})

	for _, stats := range cluster.Stats() {
		require.Equal(t, stats.ActiveCount, stats.IdleCount)
	}

	// Route the first command to a different node to exercise MOVED with Do.
	slot := Slot(first)
	cluster.mu.Lock()
	owner := cluster.mapping[slot][0]
	for addr := range cluster.masters {
		if addr != owner {
			cluster.mapping[slot] = []string{addr}
			break
		}
	}
	cluster.mu.Unlock()

	reply, err := commandOnBorrowed(cluster, "GET", first)
	require.NoError(t, err)
	value, err := stringReply(reply)
	require.NoError(t, err)
	require.Equal(t, "hello", value)
	_, err = commandOnBorrowed(cluster, "MGET", first, second)
	require.True(t, IsCrossSlot(err), "MGET across slots: %v", err)
}

func TestClusterRedisWithReplica(t *testing.T) {
	fn, ports := StartClusterWithReplicas(t, nil)
	defer fn()
	for i, p := range ports {
		ports[i] = ":" + p
	}

	t.Run("refresh startup nodes a replica", func(t *testing.T) { testClusterRefreshStartWithReplica(t, ports) })
	t.Run("conn readonly", func(t *testing.T) { testConnReadOnlyWithReplicas(t, ports) })
	t.Run("layout refresh", func(t *testing.T) { testLayoutRefreshWithReplica(t, ports) })
	t.Run("layout moved", func(t *testing.T) { testLayoutMovedWithReplica(t, ports) })
}

func assertMapping(t *testing.T, mapping [HashSlots][]string, masterPorts, replicaPorts []string) {
	expectedMappingNodes := 1 // at least a master node
	if len(replicaPorts) > 0 {
		// if there are replicas, then we expected 2 mapping nodes (master+replica)
		expectedMappingNodes = 2
	}
	for _, maps := range mapping {
		if assert.Equal(t, expectedMappingNodes, len(maps), "Mapping has %d node(s)", expectedMappingNodes) {
			if assert.NotEmpty(t, maps[0]) {
				split := strings.Index(maps[0], ":")
				assert.Contains(t, masterPorts, maps[0][split:], "expected master")
			}
			if len(maps) > 1 && assert.NotEmpty(t, maps[1]) {
				split := strings.Index(maps[1], ":")
				assert.Contains(t, replicaPorts, maps[1][split:], "expected replica")
			}
		}
	}
}

func testLayoutRefreshWithReplica(t *testing.T, ports []string) {
	var count int
	c := &Cluster{
		StartupNodes: []string{ports[0]},
		LayoutRefresh: func(old, new [HashSlots][]string) {
			for slot, maps := range old {
				assert.Len(t, maps, 0, "slot %d", slot)
			}
			for slot, maps := range new {
				assert.Len(t, maps, 2, "slot %d", slot)
			}
			count++
		},
	}
	defer func() { _ = c.Close() }()

	// LayoutRefresh is called synchronously when Refresh call is explicit
	require.NoError(t, c.Refresh())
	require.Equal(t, count, 1)
}

func testLayoutMovedWithReplica(t *testing.T, ports []string) {
	var count int64
	done := make(chan bool, 1)
	c := &Cluster{
		StartupNodes: []string{ports[0]},
		LayoutRefresh: func(old, new [HashSlots][]string) {
			for slot, maps := range old {
				if slot == 15495 { // slot of key "a"
					assert.Len(t, maps, 1, "slot %d", slot)
					continue
				}
				assert.Len(t, maps, 0, "slot %d", slot)
			}
			for slot, maps := range new {
				assert.Len(t, maps, 2, "slot %d", slot)
			}
			atomic.AddInt64(&count, 1)
			done <- true
		},
	}
	defer func() { _ = c.Close() }()

	conn := c.GetCmd().conn.(*clusterConn)
	defer func() { _ = conn.Close() }()

	// Bind to the startup node before asking for a key in another node's slot.
	_, _, err := conn.bind(-1)
	require.NoError(t, err)
	_, err = conn.Do("GET", "a")
	require.ErrorContains(t, err, "MOVED")

	// LayoutRefresh call might not have completed yet, so wait for the channel
	// receive, or fail after a second.
	waitForClusterRefresh(c, nil)

	select {
	case <-time.After(time.Second):
		require.Fail(t, "LayoutRefresh call not done after timeout")
	case <-done:
		count := atomic.LoadInt64(&count)
		require.Equal(t, int(count), 1)
	}
}

func testClusterRefresh(t *testing.T, ports []string) {
	c := &Cluster{
		StartupNodes: []string{ports[0]},
	}
	defer func() { _ = c.Close() }()

	err := c.Refresh()
	if assert.NoError(t, err, "Refresh") {
		assertMapping(t, c.mapping, ports, nil)
	}
}

func testClusterRefreshStartWithReplica(t *testing.T, ports []string) {
	c := &Cluster{
		StartupNodes: []string{ports[len(ports)-1]}, // last port is a replica
	}
	defer func() { _ = c.Close() }()

	err := c.Refresh()
	if assert.NoError(t, err, "Refresh") {
		assertMapping(t, c.mapping, ports[:NumClusterNodes], ports[NumClusterNodes:])
	}
}

func TestClusterRefreshAllFail(t *testing.T) {
	s := redisfixture.StartMockServer(t, func(cmd string, args ...string) any {
		return redisfixture.Error("nope")
	})
	defer s.Close()

	c := &Cluster{
		StartupNodes: []string{s.Addr},
	}
	defer func() { _ = c.Close() }()

	if err := c.Refresh(); assert.Error(t, err, "Refresh") {
		assert.Contains(t, err.Error(), "all nodes failed", "expected message")
		assert.Contains(t, err.Error(), "nope", "expected server message")
	}
	require.NoError(t, c.Close(), "Close")
}

func TestClusterNoNode(t *testing.T) {
	c := &Cluster{}
	defer func() { _ = c.Close() }()

	conn := c.GetCmd().conn.(*clusterConn)
	_, err := conn.Do("A")
	if assert.Error(t, err, "Do") {
		assert.Contains(t, err.Error(), "failed to get a connection", "expected message")
	}
	if err := conn.bindKeys(); assert.Error(t, err, "Bind without key") {
		assert.Contains(t, err.Error(), "failed to get a connection", "expected message")
	}
	if err := conn.bindKeys("A"); assert.Error(t, err, "Bind with key") {
		assert.Contains(t, err.Error(), "failed to get a connection", "expected message")
	}
}

func testClusterNeedsRefresh(t *testing.T, ports []string) {
	c := &Cluster{
		StartupNodes: ports,
	}
	defer func() { _ = c.Close() }()

	conn := c.GetCmd().conn.(*clusterConn)
	defer func() { _ = conn.Close() }()

	// at this point, no mapping is stored
	c.mu.Lock()
	for i, v := range c.mapping {
		if !assert.Empty(t, v, "No addr for %d", i) {
			break
		}
	}
	c.mu.Unlock()

	// calling Do may or may not generate a MOVED error (it will get a
	// random node, because no mapping is known yet)
	_, _ = conn.Do("GET", "b")

	waitForClusterRefresh(c, func() {
		for i, v := range c.mapping {
			if !assert.NotEmpty(t, v, "Addr for %d", i) {
				break
			}
		}
	})
}

func testClusterClose(t *testing.T, ports []string) {
	c := &Cluster{
		StartupNodes: []string{ports[0]},
		DialOptions:  []DialOption{DialConnectTimeout(2 * time.Second)},
		CreatePool:   createPool,
	}
	defer func() { _ = c.Close() }()

	require.NoError(t, c.Refresh())

	// get some connections before closing
	connUnbound := c.GetCmd().conn
	defer func() { _ = connUnbound.Close() }()

	connBound := c.GetCmd().conn.(*clusterConn)
	defer func() { _ = connBound.Close() }()
	_ = connBound.bindKeys("b")

	connRetry := c.GetCmd().conn
	defer func() { _ = connRetry.Close() }()
	connRetry, _ = newRetryConn(connRetry, 3, time.Millisecond)

	// close the cluster and check that all API works as expected
	assert.NoError(t, c.Close(), "Close")

	if err := c.Close(); assert.Error(t, err, "Close after Close") {
		assert.Contains(t, err.Error(), "redix: cluster closed", "expected message")
	}
	if conn := c.GetCmd().conn; assert.Error(t, conn.Err(), "GetCmd after Close") {
		assert.Contains(t, conn.Err().Error(), "redix: cluster closed", "expected message")
	}
	if _, err := c.Dial(); assert.Error(t, err, "Dial after Close") {
		assert.Contains(t, err.Error(), "redix: cluster closed", "expected message")
	}
	if err := c.Refresh(); assert.Error(t, err, "Refresh after Close") {
		assert.Contains(t, err.Error(), "redix: cluster closed", "expected message")
	}

	if _, err := connUnbound.Do("SET", "a", 1); assert.Error(t, err, "unbound connection Do") {
		assert.Contains(t, err.Error(), "redix: cluster closed", "expected message")
	}
	// connection was bound pre-cluster-close, so it already has a valid connection
	if _, err := connBound.Do("SET", "b", 1); assert.NoError(t, err, "bound connection Do") {
		err = connBound.Close()
		assert.NoError(t, err)
	}
	if _, err := connRetry.Do("GET", "a"); assert.Error(t, err, "retry connection Do") {
		assert.Contains(t, err.Error(), "redix: cluster closed", "expected message")
	}

	// Stats still works after Close
	stats := c.Stats()
	assert.True(t, len(stats) > 0)
}

func testClusterClosedRefresh(t *testing.T, ports []string) {
	c := &Cluster{StartupNodes: ports}
	conn := c.GetCmd().conn
	defer func() { _ = conn.Close() }()

	require.NoError(t, c.Close())
	_, err := conn.Do("SET", "a", 1)
	require.ErrorContains(t, err, "redix: cluster closed")
	require.ErrorContains(t, c.Refresh(), "redix: cluster closed")

	c.mu.RLock()
	defer c.mu.RUnlock()
	require.False(t, c.refreshing)
}

func TestClusterPoolDiscardsBrokenConnection(t *testing.T) {
	for _, wait := range []time.Duration{0, time.Second} {
		t.Run(wait.String(), func(t *testing.T) {
			client, peer := net.Pipe()
			defer peer.Close()
			broken := newConn(client, 0, 0)
			require.NoError(t, broken.Close())

			pool := &Pool{MaxIdle: 1, dialFn: func() (connWithCtx, error) { return broken, nil }}
			t.Cleanup(func() { require.NoError(t, pool.Close()) })
			c := &Cluster{PoolWaitTime: wait}
			conn, err := c.getFromPool(baseCtx(), pool)
			require.ErrorIs(t, err, broken.Err())
			require.Nil(t, conn)
			require.Zero(t, pool.ActiveCount())
		})
	}
}

func TestGetPoolTimedOut(t *testing.T) {
	s := redisfixture.StartMockServer(t, func(cmd string, args ...string) any {
		return nil
	})
	defer s.Close()

	p := &Pool{
		MaxActive: 1,
		dialFn: func() (connWithCtx, error) {
			return dial("tcp", s.Addr)
		},
		Wait: true,
	}
	c := Cluster{
		PoolWaitTime: 100 * time.Millisecond,
	}
	defer func() { _ = c.Close() }()

	conn, err := c.getFromPool(baseCtx(), p)
	if assert.NoError(t, err) {
		defer func() { _ = conn.Close() }()
	}

	// second connection should be failed because we only have 1 MaxActive
	start := time.Now()
	_, err = c.getFromPool(baseCtx(), p)
	if assert.Error(t, err) {
		assert.Equal(t, context.DeadlineExceeded, err)
		assert.True(t, time.Since(start) >= 100*time.Millisecond)
	}
}

// TestGetPoolWaitOnFull test that we could get the connection when the pool
// is full and we can wait for it
func TestGetPoolWaitOnFull(t *testing.T) {
	s := redisfixture.StartMockServer(t, func(cmd string, args ...string) any {
		return nil
	})
	defer s.Close()

	var (
		usageTime = 100 * time.Millisecond // how long the connection will be used
		waitTime  = 3 * usageTime          // how long we want to wait
	)

	p := &Pool{
		MaxActive: 1,
		dialFn: func() (connWithCtx, error) {
			return dial("tcp", s.Addr)
		},
		Wait: true,
	}
	c := Cluster{
		PoolWaitTime: waitTime,
	}
	defer func() { _ = c.Close() }()

	// first connection OK
	conn, err := c.getFromPool(baseCtx(), p)
	assert.NoError(t, err)

	// second connection should be failed because we only have 1 MaxActive
	start := time.Now()
	_, err = c.getFromPool(baseCtx(), p)
	if assert.Error(t, err) {
		assert.Equal(t, context.DeadlineExceeded, err)
		assert.True(t, time.Since(start) >= waitTime)
	}

	go func() {
		time.Sleep(usageTime) // sleep before close, to simulate waiting for connection
		_ = conn.Close()
	}()

	start = time.Now()
	conn2, err := c.getFromPool(baseCtx(), p)
	if assert.NoError(t, err) {
		assert.True(t, time.Since(start) >= usageTime)
	}
	_ = conn2.Close()
}

func createPool(addr string, opts ...DialOption) (*Pool, error) {
	return &Pool{
		MaxIdle:     5,
		MaxActive:   10,
		IdleTimeout: time.Minute,
		dialFn: func() (connWithCtx, error) {
			return dial("tcp", addr, opts...)
		},
		TestOnBorrow: func(c CmdConn, _ time.Time) error {
			return c.Cmd("PING").Err()
		},
	}, nil
}

// waits for a running Cluster.refresh call to complete before calling fn.
// Note that fn is called while the Cluster's lock is held - to just wait
// for refresh to complete and continue without holding the lock, simply
// pass nil as fn - the lock is released before this call returns.
func waitForClusterRefresh(cluster *Cluster, fn func()) {
	// wait for refreshing to become false again
	cluster.mu.Lock()
	for cluster.refreshing {
		cluster.mu.Unlock()
		time.Sleep(100 * time.Millisecond)
		cluster.mu.Lock()
	}
	if fn != nil {
		fn()
	}
	cluster.mu.Unlock()
}

type redisCmd struct {
	name       string
	args       []any
	resp       any // if resp is of type lenResult, asserts that there is a result at least this long
	errPattern string
}

type lenResult int

func TestCommands(t *testing.T) {
	cmdsPerGroup := map[string][]redisCmd{
		"cluster": {
			{"CLUSTER", []any{"INFO"}, lenResult(10), ""},
			{"READONLY", nil, "OK", ""},
			{"READWRITE", nil, "OK", ""},
			{"CLUSTER", []any{"COUNTKEYSINSLOT", 12345}, int64(0), ""},
			{"CLUSTER", []any{"KEYSLOT", "a"}, int64(15495), ""},
			{"CLUSTER", []any{"NODES"}, lenResult(100), ""},
		},
		"connection": {
			{"AUTH", []any{"pwd"}, nil, "AUTH"},
			{"ECHO", []any{"a"}, []byte("a"), ""},
			{"PING", nil, "PONG", ""},
			{"SELECT", []any{1}, nil, `ERR (SELECT is not allowed in cluster mode|DB index is out of range)`},
			{"QUIT", nil, "OK", ""},
		},
		"hashes": {
			{"HSET", []any{"ha", "f1", "1"}, int64(1), ""},
			{"HLEN", []any{"ha"}, int64(1), ""},
			{"HEXISTS", []any{"ha", "f1"}, int64(1), ""},
			{"HDEL", []any{"ha", "f1", "f2"}, int64(1), ""},
			{"HINCRBY", []any{"hb", "f1", "1"}, int64(1), ""},
			{"HINCRBYFLOAT", []any{"hb", "f2", "0.5"}, []byte("0.5"), ""},
			{"HKEYS", []any{"hb"}, []any{[]byte("f1"), []byte("f2")}, ""},
			{"HMGET", []any{"hb", "f1", "f2"}, []any{[]byte("1"), []byte("0.5")}, ""},
			{"HMSET", []any{"hc", "f1", "a", "f2", "b"}, "OK", ""},
			{"HSET", []any{"ha", "f1", "2"}, int64(1), ""},
			{"HGET", []any{"ha", "f1"}, []byte("2"), ""},
			{"HGETALL", []any{"ha"}, []any{[]byte("f1"), []byte("2")}, ""},
			{"HSETNX", []any{"ha", "f2", "3"}, int64(1), ""},
			//{"HSTRLEN", []any{"hb", "f2"}, int64(3), ""}, // redis 3.2 only
			{"HVALS", []any{"hb"}, []any{[]byte("1"), []byte("0.5")}, ""},
			{"HSCAN", []any{"hb", 0}, lenResult(2), ""},
		},
		"hyperloglog": {
			{"PFADD", []any{"hll", "a", "b", "c"}, int64(1), ""},
			{"PFCOUNT", []any{"hll"}, int64(3), ""},
			{"PFADD", []any{"hll2", "d"}, int64(1), ""},
			{"PFMERGE", []any{"hll", "hll2"}, nil, "CROSSSLOT"},
		},
		"keys": {
			// connection will bind to the node that serves slot of "k1"
			{"SET", []any{"k1", "z"}, "OK", ""},
			{"EXISTS", []any{"k1"}, int64(1), ""},
			{"DUMP", []any{"k1"}, lenResult(10), ""},
			{"EXPIRE", []any{"k1", 10}, int64(1), ""},
			{"EXPIREAT", []any{"k1", time.Now().Add(time.Hour).Unix()}, int64(1), ""},
			{"KEYS", []any{"z*"}, []any{}, ""}, // KEYS is supported, but uses a random node and returns keys from that node (undeterministic)
			{"MOVE", []any{"k1", 2}, nil, `ERR (MOVE is not allowed in cluster mode|DB index is out of range)`},
			{"PERSIST", []any{"k1"}, int64(1), ""},
			{"PEXPIRE", []any{"k1", 10000}, int64(1), ""},
			{"PEXPIREAT", []any{"k1", time.Now().Add(time.Hour).UnixNano() / int64(time.Millisecond)}, int64(1), ""},
			{"PTTL", []any{"k1"}, lenResult(3500000), ""},
			// RANDOMKEY is not deterministic
			{"RENAME", []any{"k1", "k2"}, nil, "CROSSSLOT"},
			{"RENAMENX", []any{"k1", "k2"}, nil, "CROSSSLOT"},
			{"SCAN", []any{0}, lenResult(2), ""}, // works, but only for the keys on that random node
			{"TTL", []any{"k1"}, lenResult(3000), ""},
			{"TYPE", []any{"k1"}, "string", ""},
			{"DEL", []any{"k1"}, int64(1), ""},
			{"SADD", []any{"k1", "a", "z", "d"}, int64(3), ""},
			{"SORT", []any{"k1", "ALPHA"}, []any{[]byte("a"), []byte("d"), []byte("z")}, ""},
			{"DEL", []any{"a", "b"}, nil, "CROSSSLOT"},
		},
		"lists": {
			{"LPUSH", []any{"l1", "a", "b", "c"}, int64(3), ""},
			{"LINDEX", []any{"l1", 1}, []byte("b"), ""},
			{"LINSERT", []any{"l1", "BEFORE", "b", "d"}, int64(4), ""},
			{"LLEN", []any{"l1"}, int64(4), ""},
			{"LPOP", []any{"l1"}, []byte("c"), ""},
			{"LPUSHX", []any{"l1", "e"}, int64(4), ""},
			{"LRANGE", []any{"l1", 0, 1}, []any{[]byte("e"), []byte("d")}, ""},
			{"LREM", []any{"l1", 0, "d"}, int64(1), ""},
			{"LSET", []any{"l1", 0, "f"}, "OK", ""},
			{"LTRIM", []any{"l1", 0, 3}, "OK", ""},
			{"RPOP", []any{"l1"}, []byte("a"), ""},
			{"RPOPLPUSH", []any{"l1", "l2"}, nil, "CROSSSLOT"},
			{"RPUSH", []any{"l1", "g"}, int64(3), ""},
			{"RPUSH", []any{"l1", "h"}, int64(4), ""},
			{"BLPOP", []any{"l1", 1}, lenResult(2), ""},
			{"BRPOP", []any{"l1", 1}, lenResult(2), ""},
			{"BRPOPLPUSH", []any{"l1", "l2", 1}, nil, "CROSSSLOT"},
		},
		"pubsub": {
			{"PUBSUB", []any{"NUMPAT"}, lenResult(0), ""},
		},
		"scripting": {
			{"SCRIPT", []any{"FLUSH"}, "OK", ""},
			{"SCRIPT", []any{"EXISTS", "return GET x"}, []any{int64(0)}, ""},
			// to actually use scripts with keys, conn.Bind must be called to select the right node
		},
		"server": {
			{"CLIENT", []any{"LIST"}, lenResult(10), ""},
			{"COMMAND", nil, lenResult(50), ""},
			{"INFO", nil, lenResult(100), ""},
			{"TIME", nil, lenResult(2), ""},
		},
		"sets": {
			{"SADD", []any{"t1", "a", "b"}, int64(2), ""},
			{"SADD", []any{"{t1}.b", "c", "b"}, int64(2), ""},
			{"SCARD", []any{"t1"}, int64(2), ""},
			{"SDIFF", []any{"t1", "t2"}, nil, "CROSSSLOT"},
			{"SDIFFSTORE", []any{"{t1}.3", "t1", "{t1}.2"}, int64(2), ""},
			{"SINTER", []any{"t1", "{t1}.b"}, []any{[]byte("b")}, ""},
			{"SINTERSTORE", []any{"{t1}.c", "t1", "{t1}.b"}, int64(1), ""},
			{"SISMEMBER", []any{"t1", "a"}, int64(1), ""},
			{"SMEMBERS", []any{"t1"}, lenResult(2), ""}, // order is not deterministic
			{"SMOVE", []any{"t1", "{t1}.c", "a"}, int64(1), ""},
			{"SPOP", []any{"t3{t1}"}, nil, ""},
			{"SRANDMEMBER", []any{"t3{t1}"}, nil, ""},
			{"SREM", []any{"t1", "b"}, int64(1), ""},
			{"SSCAN", []any{"{t1}.b", 0}, lenResult(2), ""},
			{"SUNION", []any{"{t1}.b", "{t1}.c"}, lenResult(3), ""},
			{"SUNIONSTORE", []any{"{t1}.d", "{t1}.b", "{t1}.c"}, int64(3), ""},
		},
		"sortedsets": {
			{"ZADD", []any{"z1", 1, "m1", 2, "m2", 3, "m3"}, int64(3), ""},
			{"ZCARD", []any{"z1"}, int64(3), ""},
			{"ZCOUNT", []any{"z1", "(1", "3"}, int64(2), ""},
			{"ZINCRBY", []any{"z1", 1, "m1"}, []byte("2"), ""},
			{"ZINTERSTORE", []any{"z2", 1, "z1"}, nil, "CROSSSLOT"},
			{"ZLEXCOUNT", []any{"z1", "[m1", "[m2"}, int64(2), ""},
			{"ZRANGE", []any{"z1", 0, 0}, []any{[]byte("m1")}, ""},
			{"ZRANGEBYLEX", []any{"z1", "[m1", "(m2"}, []any{[]byte("m1")}, ""},
			{"ZRANGEBYSCORE", []any{"z1", "(2", "3"}, []any{[]byte("m3")}, ""},
			{"ZRANK", []any{"z1", "m3"}, int64(2), ""},
			{"ZREM", []any{"z1", "m1"}, int64(1), ""},
			// TODO : complete commands...
			{"ZSCORE", []any{"z1", "m3"}, []byte("3"), ""},
		},
		"strings": {
			{"APPEND", []any{"s1", "a"}, int64(1), ""},
			{"BITCOUNT", []any{"s1"}, int64(3), ""},
			{"GET", []any{"s1"}, []byte("a"), ""},
			{"MSET", []any{"s2", "b", "s3", "c"}, "", "CROSSSLOT"},
			{"SET", []any{"s{b}", "b"}, "OK", ""},
			{"SET", []any{"s{bcd}", "c"}, "OK", ""},
			// keys "b" (3300) and "bcd" (1872) are both in a hash slot < 5000, so on same node for this test
			// yet it still fails with CROSSSLOT (i.e. redis does not accept multi-key commands that don't
			// strictly hash to the same slot, regardless of which host serves them).
			{"MGET", []any{"s{b}", "s{bcd}"}, "", "CROSSSLOT"},
		},
		"transactions": {
			{"DISCARD", nil, "", "ERR DISCARD without MULTI"},
			{"EXEC", nil, "", "ERR EXEC without MULTI"},
			{"MULTI", nil, "OK", ""},
			{"SET", []any{"tr1", 1}, "OK", ""},
			{"WATCH", []any{"tr1"}, "OK", ""},
			{"UNWATCH", nil, "OK", ""},
			// to actually use transactions, conn.Bind must be called to select the right node
		},
	}

	fn, ports := StartCluster(t, nil)
	defer fn()

	for i, p := range ports {
		ports[i] = ":" + p
	}
	c := &Cluster{
		StartupNodes: ports,
		DialOptions:  []DialOption{DialConnectTimeout(2 * time.Second)},
		CreatePool:   createPool,
	}
	defer func() { _ = c.Close() }()

	require.NoError(t, c.Refresh(), "Refresh")

	t.Run("pubsub", func(t *testing.T) {
		runPubSubCommands(t, c)
	})
	t.Run("stream", func(t *testing.T) {
		runStreamCommands(t, c)
	})
	t.Run("script", func(t *testing.T) {
		runScriptCommands(t, c)
	})

	var wg sync.WaitGroup
	wg.Add(len(cmdsPerGroup))
	for _, cmds := range cmdsPerGroup {
		go runCommands(t, c, cmds, &wg)
	}
	wg.Add(1)
	go runTransactionsCommands(t, c, &wg)

	wg.Wait()

	assert.NoError(t, c.Close(), "Cluster Close")
}

func runTransactionsCommands(t *testing.T, c *Cluster, wg *sync.WaitGroup) {
	defer wg.Done()

	conn := c.GetCmd().conn.(*clusterConn)
	defer func() { _ = conn.Close() }()
	require.NoError(t, conn.bindKeys("tr{a}1", "tr{a}2"), "Bind")

	_, err := conn.Do("WATCH", "tr{a}1")
	assert.NoError(t, err, "WATCH")
	_, err = conn.Do("MULTI")
	assert.NoError(t, err, "MULTI")
	_, err = conn.Do("SET", "tr{a}1", "a")
	assert.NoError(t, err, "SET 1")
	_, err = conn.Do("SET", "tr{a}2", "b")
	assert.NoError(t, err, "SET 2")
	_, err = conn.Do("EXEC")
	assert.NoError(t, err, "EXEC")

	reply, err := conn.Do("MGET", "tr{a}1", "tr{a}2")
	require.NoError(t, err, "MGET")
	values, present, err := receivedResult(reply, nil).MGet[string]()
	require.NoError(t, err, "MGET")
	require.Equal(t, []string{"a", "b"}, values)
	require.Equal(t, []bool{true, true}, present)
}

func runPubSubCommands(t *testing.T, c *Cluster) {
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	sub, err := c.GetPubSubWithCtx(ctx)
	require.NoError(t, err)
	defer sub.Close()
	receive := func(want PubSubEvent) {
		t.Helper()
		event, err := sub.Receive()
		require.NoError(t, err)
		require.Equal(t, want, event)
		require.Equal(t, want.PubSubKind(), event.PubSubKind())
	}
	require.NoError(t, sub.PSubscribe("ev*"))
	receive(Subscribe{Action: "psubscribe", Channel: "ev*", Count: 1})
	require.NoError(t, sub.Subscribe("e1"))
	receive(Subscribe{Action: "subscribe", Channel: "e1", Count: 2})

	_, err = commandOnBorrowed(c, "PUBLISH", "ev1", "a")
	require.NoError(t, err)
	receive(PubSubMsg{Channel: "ev1", Pattern: "ev*", Data: []byte("a")})
	_, err = commandOnBorrowed(c, "PUBLISH", "e1", "b")
	require.NoError(t, err)
	receive(PubSubMsg{Channel: "e1", Data: []byte("b")})

	require.NoError(t, sub.Ping("ready"))
	receive(PubSubPong{Data: "ready"})
	require.NoError(t, sub.Unsubscribe())
	receive(Subscribe{Action: "unsubscribe", Channel: "e1", Count: 1})
	require.NoError(t, sub.PUnsubscribe())
	receive(Subscribe{Action: "punsubscribe", Channel: "ev*", Count: 0})
}

func runStreamCommands(t *testing.T, c *Cluster) {
	const key = "{events}:orders"
	const otherKey = "{events}:invoices"
	t.Cleanup(func() {
		_, err := commandOnBorrowed(c, "DEL", key, otherKey)
		assert.NoError(t, err)
	})

	writer := c.GetStream()
	defer writer.Close()
	require.NoError(t, writer.CreateGroup(key, "workers", "0", true))
	id, err := writer.Add(key, "*", "name", "order")
	require.NoError(t, err)
	otherID, err := writer.Add(otherKey, "*", "name", "invoice")
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	reader, err := c.GetStreamWithCtx(ctx)
	require.NoError(t, err)
	defer reader.Close()
	cursor := StreamCursor{Key: key, ID: "0"}
	batches, err := reader.Read(1, 0, cursor, StreamCursor{Key: otherKey, ID: "0"})
	require.NoError(t, err)
	require.Len(t, batches, 2)
	require.Equal(t, key, batches[0].Name)
	require.Equal(t, id, batches[0].Messages[0].ID)
	require.Equal(t, otherKey, batches[1].Name)
	require.Equal(t, otherID, batches[1].Messages[0].ID)

	_, err = reader.Read(0, 0, cursor, StreamCursor{Key: "{elsewhere}:events", ID: "0"})
	require.True(t, IsCrossSlot(err), "%v", err)

	cursor.ID = ">"
	batches, err = reader.ReadGroup("workers", "worker-1", 0, 0, cursor)
	require.NoError(t, err)
	require.Equal(t, []StreamBatch{{Name: key, Messages: []StreamMsg{
		{ID: id, Fields: []T2[string, []byte]{{V0: "name", V1: []byte("order")}}},
	}}}, batches)
	acknowledged, err := reader.Ack(key, "workers", id)
	require.NoError(t, err)
	require.EqualValues(t, 1, acknowledged)
}

func runScriptCommands(t *testing.T, c *Cluster) {
	const key1, key2 = "scr{a}1", "scr{a}2"
	script := NewScript(2, `
		redis.call("SET", KEYS[1], ARGV[1])
		redis.call("SET", KEYS[2], ARGV[2])
		return 1
	`)

	conn := c.GetCmd()
	defer conn.Close()

	result, present, err := conn.Eval(script, key1, key2, "x", "y").Get[int64]()
	require.NoError(t, err)
	require.True(t, present)
	require.EqualValues(t, 1, result)

	value, present, err := conn.Cmd("GET", key2).Get[string]()
	require.NoError(t, err)
	require.True(t, present)
	require.Equal(t, "y", value)

	require.NoError(t, script.SendHash(conn, key1, key2, "x", "y"))
	require.NoError(t, conn.Flush())
	result, present, err = conn.Receive().Get[int64]()
	require.NoError(t, err)
	require.True(t, present)
	require.EqualValues(t, 1, result)

	_, _, err = conn.Eval(script, key1, "scr{b}2", "x", "y").Get[int64]()
	require.True(t, IsCrossSlot(err), "%v", err)
	err = conn.Cmd("DEL", key1, key2).Err()
	require.NoError(t, err)
}

func runCommands(t *testing.T, c *Cluster, cmds []redisCmd, wg *sync.WaitGroup) {
	defer wg.Done()

	for _, cmd := range cmds {
		conn := c.GetCmd().conn
		res, err := decodedTestReply(conn.Do(cmd.name, cmd.args...))
		if cmd.errPattern != "" {
			if assert.Error(t, err, cmd.name) {
				assert.Regexp(t, cmd.errPattern, err.Error(), cmd.name)
			}
		} else {
			assert.NoError(t, err, cmd.name)
			if lr, ok := cmd.resp.(lenResult); ok {
				switch res := res.(type) {
				case []byte:
					assert.True(t, len(res) >= int(lr), "result has at least %d bytes, has %d", lr, len(res))
				case []any:
					assert.True(t, len(res) >= int(lr), "result array has at least %d items, has %d", lr, len(res))
				case int64:
					assert.True(t, res >= int64(lr), "result is at least %d, is %d", lr, res)
				default:
					t.Errorf("unexpected result type %T", res)
				}
			} else {
				if !assert.Equal(t, cmd.resp, res, cmd.name) {
					t.Logf("%T vs %T", cmd.resp, res)
				}
			}
		}
		require.NoError(t, conn.Close(), "Close")
	}
}
