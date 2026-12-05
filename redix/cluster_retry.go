package redix

import (
	"fmt"
	"slices"
	"time"
)

// doQuery follows redirects while selecting the initial node for a query.
func (c *clusterConn) doQuery(command string, args ...any) (Value, error) {
	if !c.unbound() {
		return c.Do(command, args...)
	}
	retry := retryConn{c: c, maxAttempts: 4, tryAgainDelay: 25 * time.Millisecond}
	return retry.do(command, args...)
}

type retryConn struct {
	c *clusterConn

	maxAttempts   int
	tryAgainDelay time.Duration
}

func (rc *retryConn) do(cmd string, args ...any) (Value, error) {
	var asking bool
	var lastErr error
	for attempt := 1; rc.maxAttempts <= 0 || attempt <= rc.maxAttempts; attempt++ {
		if asking {
			if _, err := rc.c.Do("ASKING"); err != nil {
				return Value{}, err
			}
		}

		reply, err := rc.c.Do(cmd, args...)
		redirect := parseRedir(err)
		if redirect == nil && !isTryAgain(err) {
			return reply, err
		}
		lastErr = err
		if attempt == rc.maxAttempts {
			break
		}
		if redirect == nil {
			time.Sleep(rc.tryAgainDelay)
			continue
		}

		asking = redirect.Type == "ASK"
		if err := rc.redirect(redirect, asking); err != nil {
			return Value{}, err
		}
	}
	return Value{}, fmt.Errorf("redix: cluster too many attempts: %w", lastErr)
}

func (rc *retryConn) redirect(redirect *redirError, asking bool) error {
	c := rc.c
	cluster := c.cluster
	c.mu.Lock()
	if c.err != nil {
		err := c.err
		c.mu.Unlock()
		return err
	}
	readOnly, source := c.readOnly && !asking, c.boundAddr
	closeErr := c.closeLocked()
	c.rc, c.boundAddr = nil, ""
	c.mu.Unlock()

	if closeErr != nil {
		go cluster.reportBackgroundError(RetryCloseConn, closeErr)
	}
	if readOnly {
		cluster.mu.RLock()
		readOnly = !slices.Contains(cluster.mapping[redirect.NewSlot], source)
		cluster.mu.RUnlock()
	}

	addr := redirectAddress(redirect.Addr, source)
	var conn connWithCtx
	var err error
	if readOnly {
		conn, addr, err = cluster.getConnForSlot(baseCtx(), redirect.NewSlot, c.forceDial, true)
	} else {
		conn, err = cluster.getConnForAddr(baseCtx(), addr, c.forceDial)
	}
	if err != nil {
		return err
	}

	c.mu.Lock()
	if c.err != nil {
		err := c.err
		c.mu.Unlock()
		reportErr(conn.Close())
		return err
	}
	c.rc, c.boundAddr, c.readOnly = conn, addr, readOnly
	c.mu.Unlock()
	return nil
}
