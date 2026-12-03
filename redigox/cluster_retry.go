package redigox

import (
	"errors"
	"fmt"
	"slices"
	"time"
)

// RetryConn wraps the connection c (which must be a *ClusterConn) into a
// connection that automatically handles cluster redirections (MOVED and ASK
// replies) and retries for TRYAGAIN errors.  Only Do, Close and Err can be
// called on that connection, all other methods return an error.
//
// The maxAtt parameter indicates the maximum number of attempts to
// successfully execute the command. The tryAgainDelay is the duration to wait
// before retrying a TRYAGAIN error.
//
// The only case where it returns a non-nil error is if c is not a
// *ClusterConn.
func RetryConn(c Conn, maxAtt int, tryAgainDelay time.Duration) (Conn, error) {
	cc, ok := c.(*ClusterConn)
	if !ok {
		return nil, errors.New("redigox: cluster connection is not a *ClusterConn")
	}
	return &retryConn{c: cc, maxAttempts: maxAtt, tryAgainDelay: tryAgainDelay}, nil
}

type retryConn struct {
	c *ClusterConn

	maxAttempts   int           // immutable
	tryAgainDelay time.Duration // immutable
}

func (rc *retryConn) Do(cmd string, args ...any) (any, error) {
	var asking bool
	var lastErr error
	for attempt := 1; rc.maxAttempts <= 0 || attempt <= rc.maxAttempts; attempt++ {
		if asking {
			if _, err := rc.c.Do("ASKING"); err != nil {
				return nil, err
			}
		}

		reply, err := rc.c.Do(cmd, args...)
		redirect := ParseRedir(err)
		if redirect == nil && !IsTryAgain(err) {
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

func (rc *retryConn) redirect(redirect *RedirError, asking bool) error {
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

	if closeErr != nil && cluster.BgError != nil {
		go cluster.BgError(RetryCloseConn, closeErr)
	}
	if readOnly {
		cluster.mu.RLock()
		readOnly = !slices.Contains(cluster.mapping[redirect.NewSlot], source)
		cluster.mu.RUnlock()
	}

	addr := redirectAddress(redirect.Addr, source)
	var conn Conn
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
		_ = conn.Close()
		return err
	}
	c.rc, c.boundAddr, c.readOnly = conn, addr, readOnly
	c.mu.Unlock()
	return nil
}

func (rc *retryConn) Err() error {
	return rc.c.Err()
}

func (rc *retryConn) Close() error {
	return rc.c.Close()
}

func (rc *retryConn) Send(_ string, _ ...any) error {
	return errors.New("redigox: cluster unsupported call to Send")
}

func (rc *retryConn) Receive() (any, error) {
	return nil, errors.New("redigox: cluster unsupported call to Receive")
}

func (rc *retryConn) Flush() error {
	return errors.New("redigox: cluster unsupported call to Flush")
}
