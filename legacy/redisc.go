//go:build ignore

package legacy

/*
Legacy: interface adapter superseded by (*redisc.Conn).Bind.

// BindConn is a convenience function that checks if c implements a Bind method
// with the right signature such as the one for a *Conn, and calls that method.
// If c doesn't implement that method, it returns an error.
func BindConn(c redis.Conn, keys ...string) error {
	if cc, ok := c.(interface {
		Bind(...string) error
	}); ok {
		return cc.Bind(keys...)
	}
	return errors.New("redisc: no Bind method")
}
*/

/*
Legacy: interface adapter superseded by (*redisc.Conn).ReadOnly.

// ReadOnlyConn is a convenience function that checks if c implements a
// ReadOnly method with the right signature such as the one for a *Conn, and
// calls that method. If c doesn't implement that method, it returns an error.
func ReadOnlyConn(c redis.Conn) error {
	if cc, ok := c.(interface {
		ReadOnly() error
	}); ok {
		return cc.ReadOnly()
	}
	return errors.New("redisc: no ReadOnly method")
}
*/

/*
Legacy: the slot helper previously accepted an unused command name.

func cmdSlot(_ string, args []any) int {
	slot := -1
	if len(args) > 0 {
		key := fmt.Sprintf("%s", args[0])
		slot = Slot(key)
	}
	return slot
}
*/

/*
Legacy: RetryConn now executes the retry loop directly in Do.

func (rc *retryConn) Do(cmd string, args ...any) (any, error) {
	return rc.do(cmd, args...)
}
*/

/*
Legacy: manual slice membership check superseded by slices.Contains.

func isIn(list []string, v string) bool {
	for _, vv := range list {
		if v == vv {
			return true
		}
	}
	return false
}
*/

/*
Legacy: Cluster.Close previously checked for errors from redis.Pool.Close, which always returns nil.

		for _, p := range c.pools {
			if e := p.Close(); e != nil && err == nil {
				// note that Pool.Close always returns nil.
				err = e
			}
		}
*/
