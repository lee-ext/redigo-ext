package redigox

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"net"
	"slices"
	"strconv"
	"sync"
	"time"
)

// HashSlots is the number of slots supported by redis cluster.
const HashSlots = 16384

// BgErrorSrc identifies the origin of a background error as reported by calls
// to Cluster.BgError, when set.
type BgErrorSrc uint

// List of possible BgErrorSrc values.
const (
	// ClusterRefresh indicates the error comes from a background refresh of
	// cluster slots mapping, e.g. following reception of a MOVED error.
	ClusterRefresh BgErrorSrc = iota
	// RetryCloseConn indicates the error comes from the call to Close for a
	// previous connection, before retrying a command with a new one.
	RetryCloseConn
)

// A Cluster manages a redis cluster. If the CreatePool field is not nil, a
// Pool is used for each node in the cluster to get connections via Get.
// If it is nil or if Dial is called, Dial is used to get the connection.
//
// All fields must be set prior to using the Cluster value, and must not be
// changed afterwards, as that could be a data race.
type Cluster struct {
	// StartupNodes is the list of initial nodes that make up the cluster. The
	// values are expected as "address:port" (e.g.: "127.0.0.1:6379").
	StartupNodes []string

	// DialOptions is the list of options to set on each new connection.
	DialOptions []DialOption

	// CreatePool is the function to call to create a Pool for the
	// specified TCP address, using the provided options as set in DialOptions.
	// If this field is not nil, a Pool is created for each node in the
	// cluster and the pool is used to manage the connections returned by Get.
	CreatePool func(address string, options ...DialOption) (*Pool, error)

	// PoolWaitTime is the time to wait when getting a connection from a pool
	// configured with MaxActive > 0 and Wait set to true, and MaxActive
	// connections are already in use.
	//
	// If <= 0, there is no wait timeout, it will wait
	// indefinitely if Pool.Wait is true.
	PoolWaitTime time.Duration

	// BgError is an optional function to call when a background error occurs
	// that would otherwise go unnoticed. The source of the error is indicated
	// by the parameter of type BgErrorSrc, see the list of BgErrorSrc values
	// for possible error sources. The function may be called in a distinct
	// goroutine, it should not access shared values that are not meant to be
	// used concurrently.
	BgError func(BgErrorSrc, error)

	// LayoutRefresh is an optional function that is called each time a cluster
	// refresh is successfully executed, either by an explicit call to
	// Cluster.Refresh or e.g.  as required following a MOVED error. Note that
	// even though it is unlikely, the old and new mappings could be identical.
	// The function may be called in a separate goroutine, it should not access
	// shared values that are not meant to be used concurrently.
	LayoutRefresh func(old, new [HashSlots][]string)

	mu         sync.RWMutex        // protects following fields
	err        error               // closed cluster error
	pools      map[string]*Pool    // created pools per node address
	masters    map[string]bool     // set of known active master nodes addresses, kept up-to-date
	replicas   map[string]bool     // set of known active replica nodes addresses, kept up-to-date
	mapping    [HashSlots][]string // hash slot number to master and replica(s) addresses, master is always at [0]
	refreshing bool                // indicates if there's a refresh in progress
}

// DialCluster discovers the cluster using the supplied startup nodes and
// creates connection pools on demand. Close the returned client after use.
func DialCluster(startupNodes []string, options ...DialOption) (*Cluster, error) {
	cluster := &Cluster{
		StartupNodes: slices.Clone(startupNodes),
		DialOptions:  slices.Clone(options),
		CreatePool: func(address string, options ...DialOption) (*Pool, error) {
			return newDialPool("tcp", address, options...), nil
		},
	}
	if err := cluster.Refresh(); err != nil {
		reportError(cluster.Close())
		return nil, err
	}
	return cluster, nil
}

// Do executes one command and releases the borrowed connection. It follows
// MOVED and ASK redirects and retries TRYAGAIN replies. Use Get for operations
// that must share a connection, such as transactions and pipelines.
func (c *Cluster) Do(command string, args ...any) (any, error) {
	conn := &retryConn{
		c:             c.newConn(false),
		maxAttempts:   4,
		tryAgainDelay: 25 * time.Millisecond,
	}
	defer func() { reportError(conn.Close()) }()
	return conn.Do(command, args...)
}

// Refresh updates the cluster's internal mapping of hash slots to redis node.
// It calls CLUSTER SLOTS on each known node until one of them succeeds.
//
// It should typically be called after creating the Cluster and before using
// it. The cluster automatically keeps its mapping up-to-date afterwards, based
// on the redis commands' MOVED responses.
func (c *Cluster) Refresh() error {
	c.mu.Lock()
	err := c.err
	if err == nil {
		c.refreshing = true
	}
	c.mu.Unlock()
	if err != nil {
		return err
	}

	return c.refresh()
}

func (c *Cluster) refresh() error {
	var failures []error
	for _, addr := range c.refreshNodes() {
		m, err := c.getClusterSlots(addr)
		if err != nil {
			failures = append(failures, err)
			continue
		}

		var mapping [HashSlots][]string
		masters, replicas := make(map[string]bool), make(map[string]bool)
		for _, sm := range m {
			masters[sm.nodes[0]] = true
			for _, replica := range sm.nodes[1:] {
				replicas[replica] = true
			}
			for slot := sm.start; slot <= sm.end; slot++ {
				mapping[slot] = sm.nodes
			}
		}

		c.mu.Lock()
		c.refreshing = false
		if c.err != nil {
			err := c.err
			c.mu.Unlock()
			return err
		}
		old := c.mapping
		c.mapping, c.masters, c.replicas = mapping, masters, replicas
		var unused []*Pool
		for addr, pool := range c.pools {
			if !masters[addr] && !replicas[addr] {
				unused = append(unused, pool)
				delete(c.pools, addr)
			}
		}
		c.mu.Unlock()

		for _, pool := range unused {
			reportError(pool.Close())
		}
		if c.LayoutRefresh != nil {
			c.LayoutRefresh(old, mapping)
		}

		return nil
	}

	// reset the refreshing flag
	c.mu.Lock()
	c.refreshing = false
	c.mu.Unlock()

	return errors.Join(append([]error{errors.New("redigox: cluster all nodes failed")}, failures...)...)
}

func (c *Cluster) reportBackgroundError(source BgErrorSrc, err error) {
	if err != nil && c.BgError != nil {
		c.BgError(source, err)
		return
	}
	reportError(err)
}

func (c *Cluster) refreshNodes() []string {
	c.mu.RLock()
	defer c.mu.RUnlock()

	seen := make(map[string]bool)
	var nodes []string
	for _, group := range []map[string]bool{c.masters, c.replicas} {
		for node := range group {
			if !seen[node] {
				seen[node] = true
				nodes = append(nodes, node)
			}
		}
	}
	for _, node := range c.StartupNodes {
		if !seen[node] {
			seen[node] = true
			nodes = append(nodes, node)
		}
	}
	return nodes
}

// needsRefresh handles automatic update of the mapping, either because no node
// was found for the slot, or because a MOVED error was received.
func (c *Cluster) needsRefresh(re *RedirError) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.err != nil {
		return
	}
	if re != nil {
		// update the mapping only if the address has changed, so that if a
		// READONLY replica read returns a MOVED to a master, it doesn't overwrite
		// that slot's replicas by setting just the master (i.e. this is not a
		// MOVED because the cluster is updating, it is a MOVED because the replica
		// cannot serve that key). Same goes for a request to a random connection
		// that gets a MOVED, should not overwrite the moved-to slot's
		// configuration if the master's address is the same.
		if current := c.mapping[re.NewSlot]; len(current) == 0 || current[0] != re.Addr {
			c.mapping[re.NewSlot] = []string{re.Addr}
		} else {
			// no refresh needed, the mapping already points to this address
			return
		}
	}
	if !c.refreshing {
		// refreshing is reset only once the goroutine has finished updating the
		// mapping, so a new refresh goroutine will only be started if none is
		// running.
		c.refreshing = true
		go func() { c.reportBackgroundError(ClusterRefresh, c.refresh()) }()
	}
}

type slotMapping struct {
	start, end int
	nodes      []string // master is always at [0]
}

func (c *Cluster) getClusterSlots(addr string) ([]slotMapping, error) {
	conn, err := c.getConnForAddr(addr, false)
	if err != nil {
		return nil, err
	}
	defer func() { reportError(conn.Close()) }()

	reply, err := conn.Do("CLUSTER", "SLOTS")
	if err != nil {
		return nil, err
	}
	vals, err := Values(reply)
	if err != nil {
		return nil, err
	}

	if len(vals) == 0 {
		return nil, errors.New("redigox: cluster returned no slots")
	}
	host, _, hostErr := net.SplitHostPort(addr)
	m := make([]slotMapping, 0, len(vals))
	for _, rawRange := range vals {
		slotRange, err := Values(rawRange)
		if err != nil {
			return nil, err
		}

		var start, end int
		slotRange, err = Scan(slotRange, &start, &end)
		if err != nil {
			return nil, err
		}
		if start < 0 || end < start || end >= HashSlots || len(slotRange) == 0 {
			return nil, fmt.Errorf("redigox: cluster invalid slot range %d-%d", start, end)
		}

		sm := slotMapping{start: start, end: end}
		for _, rawNode := range slotRange {
			node, err := Values(rawNode)
			if err != nil {
				return nil, err
			}

			var nodeHost string
			var port int
			if _, err = Scan(node, &nodeHost, &port); err != nil {
				return nil, err
			}
			if port < 1 || port > 65535 {
				return nil, fmt.Errorf("redigox: cluster invalid node port %d", port)
			}
			if nodeHost == "" {
				if hostErr != nil {
					return nil, hostErr
				}
				nodeHost = host
			}
			sm.nodes = append(sm.nodes, net.JoinHostPort(nodeHost, strconv.Itoa(port)))
		}

		m = append(m, sm)
	}

	return m, nil
}

func (c *Cluster) getConnForAddr(addr string, forceDial bool) (Conn, error) {
	c.mu.RLock()
	p, err := c.pools[addr], c.err
	c.mu.RUnlock()
	if err != nil {
		return nil, err
	}
	if c.CreatePool == nil || forceDial {
		return Dial("tcp", addr, c.DialOptions...)
	}
	if p != nil {
		return c.getFromPool(p)
	}

	pool, err := c.CreatePool(addr, c.DialOptions...)
	if err != nil {
		return nil, err
	}
	if pool == nil {
		return nil, errors.New("redigox: cluster CreatePool returned nil")
	}

	c.mu.Lock()
	if err := c.err; err != nil {
		c.mu.Unlock()
		reportError(pool.Close())
		return nil, err
	}
	if p = c.pools[addr]; p == nil {
		if c.pools == nil {
			c.pools = make(map[string]*Pool)
		}
		c.pools[addr] = pool
		p = pool
	}
	c.mu.Unlock()
	if p != pool {
		reportError(pool.Close())
	}
	return c.getFromPool(p)
}

func (c *Cluster) getFromPool(p *Pool) (Conn, error) {
	ctx := context.Background()
	if c.PoolWaitTime > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, c.PoolWaitTime)
		defer cancel()
	}
	conn, err := p.getContext(ctx)
	if err != nil {
		return nil, err
	}
	if err := conn.Err(); err != nil {
		reportError(conn.Close())
		return nil, err
	}
	return conn, nil
}

var errNoNodeForSlot = errors.New("redigox: cluster no node for slot")

func (c *Cluster) getConnForSlot(slot int, forceDial, readOnly bool) (Conn, string, error) {
	c.mu.RLock()
	addrs := c.mapping[slot]
	c.mu.RUnlock()
	if len(addrs) == 0 {
		return nil, "", errNoNodeForSlot
	}

	// mapping slices are never altered, they are replaced when refreshing
	// or on a MOVED response, so it's non-racy to read them outside the lock.
	addr := addrs[0]
	if readOnly && len(addrs) > 1 {
		// get the address of a replica
		if len(addrs) == 2 {
			addr = addrs[1]
		} else {
			addr = addrs[1+rand.IntN(len(addrs)-1)] // Index 0 is the master.
		}
	} else {
		readOnly = false
	}
	conn, err := c.getNodeConn(addr, forceDial, readOnly)
	return conn, addr, err
}

func (c *Cluster) getNodeConn(addr string, forceDial, readOnly bool) (Conn, error) {
	conn, err := c.getConnForAddr(addr, forceDial)
	if err != nil || !readOnly {
		return conn, err
	}
	if _, err := conn.Do("READONLY"); err != nil {
		reportError(discardConn(conn))
		return nil, err
	}
	return conn, nil
}

func (c *Cluster) getRandomConn(forceDial, readOnly bool) (Conn, string, error) {
	addrs, _ := c.getNodeAddrs(readOnly)

	failures := []error{errors.New("redigox: cluster failed to get a connection")}
	for _, ix := range rand.Perm(len(addrs)) {
		addr := addrs[ix]
		conn, err := c.getNodeConn(addr, forceDial, readOnly)
		if err == nil {
			return conn, addr, nil
		}
		failures = append(failures, err)
	}
	return nil, "", errors.Join(failures...)
}

func (c *Cluster) getConn(preferredSlot int, forceDial, readOnly bool) (conn Conn, addr string, err error) {
	if preferredSlot >= 0 {
		conn, addr, err = c.getConnForSlot(preferredSlot, forceDial, readOnly)
		if err == errNoNodeForSlot {
			c.needsRefresh(nil)
		}
	}
	if preferredSlot < 0 || err != nil {
		slotErr := err
		conn, addr, err = c.getRandomConn(forceDial, readOnly)
		if err != nil && slotErr != nil && slotErr != errNoNodeForSlot {
			err = errors.Join(slotErr, err)
		}
	}
	return conn, addr, err
}

func (c *Cluster) getNodeAddrs(preferReplicas bool) (addrs []string, replicas bool) {
	c.mu.Lock()

	// populate nodes lazily, only once
	if c.masters == nil {
		c.masters = make(map[string]bool, len(c.StartupNodes))
		c.replicas = make(map[string]bool)

		// StartupNodes should be masters
		for _, n := range c.StartupNodes {
			c.masters[n] = true
		}
	}

	from := c.masters
	if preferReplicas && len(c.replicas) > 0 {
		from = c.replicas
		replicas = true
	}

	// grab a slice of addresses
	addrs = make([]string, 0, len(from))
	for addr := range from {
		addrs = append(addrs, addr)
	}
	c.mu.Unlock()

	return addrs, replicas
}

// Dial returns a query connection that dials a node without using its pool.
func (c *Cluster) Dial() (QueryConn, error) {
	conn := c.newConn(true)
	if conn.err != nil {
		return QueryConn{}, conn.err
	}
	return WrapConn(conn), nil
}

// Get returns a query connection that pins commands to a single node.
// Close it after use. Raw returns its underlying *ClusterConn.
func (c *Cluster) Get() QueryConn {
	return WrapConn(c.newConn(false))
}

func (c *Cluster) newConn(forceDial bool) *ClusterConn {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return &ClusterConn{
		cluster:   c,
		forceDial: forceDial,
		err:       c.err,
	}
}

// EachNode calls fn for each node in the cluster, with a connection bound to
// that node. The connection is automatically closed (and potentially returned
// to the pool if Cluster.CreatePool is set) after the function executes. Note
// that conn is not a RetryConn and using one is inappropriate, as the goal of
// EachNode is to connect to specific nodes, not to target specific keys. The
// visited nodes are those that are known at the time of the call - it does not
// force a refresh of the cluster layout. If no nodes are known, it returns an
// error.
//
// If fn returns an error, no more nodes are visited and that error is returned
// by EachNode. If replicas is true, it will visit each replica node instead,
// otherwise the primary nodes are visited. Keep in mind that if replicas is
// true, it will visit all known replicas - which is great e.g. to run
// diagnostics on each node, but can be surprising if the goal is e.g. to
// collect all keys, as it is possible that more than one node is acting as
// replica for the same primary, meaning that the same keys could be seen
// multiple times - you should be prepared to handle this scenario. The
// connection provided to fn is not a ReadOnly connection (conn.ReadOnly hasn't
// been called on it), it is up to fn to execute the READONLY redis command if
// required.
func (c *Cluster) EachNode(replicas bool, fn func(addr string, conn Conn) error) error {
	addrs, ok := c.getNodeAddrs(replicas)
	if len(addrs) == 0 || replicas && !ok {
		return errors.New("redigox: cluster no known node address")
	}

	for _, addr := range addrs {
		conn, err := c.getConnForAddr(addr, false)
		cconn := &ClusterConn{
			cluster:   c,
			boundAddr: addr,
			rc:        conn,
			// in case of error, create a failed connection and still call fn, so
			// that it can decide whether or not to keep visiting nodes.
			err: err,
		}
		err = func() error {
			defer func() { reportError(cconn.Close()) }()
			return fn(addr, cconn)
		}()
		if err != nil {
			return err
		}
	}
	return nil
}

// Close releases the resources used by the cluster. It closes all the pools
// that were created, if any.
func (c *Cluster) Close() error {
	c.mu.Lock()
	if c.err != nil {
		err := c.err
		c.mu.Unlock()
		return err
	}
	c.err = errors.New("redigox: cluster closed")
	pools := c.pools
	c.mu.Unlock()

	// Once closed, pools stays available for Stats and is no longer modified.
	for _, pool := range pools {
		reportError(pool.Close())
	}
	return nil
}

// Stats returns the current statistics for all pools. Keys are node's
// addresses.
func (c *Cluster) Stats() map[string]PoolStats {
	c.mu.RLock()
	defer c.mu.RUnlock()

	stats := make(map[string]PoolStats, len(c.pools))
	for address, pool := range c.pools {
		stats[address] = pool.Stats()
	}
	return stats
}
