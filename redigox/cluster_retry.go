package redigox

import (
	"fmt"
	"slices"
	"time"
)

type retryConn struct {
	c *clusterConn

	maxAttempts   int           // immutable
	tryAgainDelay time.Duration // immutable
}

func (rc *retryConn) do(cmd string, args ...any) (any, error) {
	var asking bool
	var lastErr error
	for attempt := 1; rc.maxAttempts <= 0 || attempt <= rc.maxAttempts; attempt++ {
		if asking {
			if _, err := rc.c.Do("ASKING"); err != nil {
				return nil, err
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
			return nil, err
		}
	}
	return nil, fmt.Errorf("redigox: cluster too many attempts: %w", lastErr)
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
	var conn connWithContext
	var err error
	if readOnly {
		conn, addr, err = cluster.getConnForSlot(redirect.NewSlot, c.forceDial, true)
	} else {
		conn, err = cluster.getConnForAddr(addr, c.forceDial)
	}
	if err != nil {
		return err
	}

	c.mu.Lock()
	if c.err != nil {
		err := c.err
		c.mu.Unlock()
		reportError(conn.Close())
		return err
	}
	c.rc, c.boundAddr, c.readOnly = conn, addr, readOnly
	c.mu.Unlock()
	return nil
}
