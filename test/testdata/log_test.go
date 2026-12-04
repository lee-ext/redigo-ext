package redigox

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
)

type cleanupTestConn struct {
	connWithContext
	do       func(command string) (any, error)
	closeErr error
}

func (c cleanupTestConn) Do(command string, _ ...any) (any, error) { return c.do(command) }
func (c cleanupTestConn) Close() error                             { return c.closeErr }
func (cleanupTestConn) Err() error                                 { return nil }

func TestQueryConnReportsCloseErrors(t *testing.T) {
	previous := errorHandler.Load()
	t.Cleanup(func() { errorHandler.Store(previous) })
	reported := make(chan error, 4)
	SetErrorHandler(func(err error) { reported <- err })

	closeErr := errors.New("close failed")
	commandErr := Error("ERR command failed")
	conn := wrapQueryConn(cleanupTestConn{
		do: func(command string) (any, error) {
			if command == "FAIL" {
				return nil, commandErr
			}
			return "PONG", nil
		},
		closeErr: closeErr,
	})
	require.ErrorIs(t, conn.Cmd("FAIL").Err(), commandErr)
	conn.Close()
	require.Len(t, reported, 1)
	require.ErrorIs(t, <-reported, closeErr)

	SetErrorHandler(nil)
	conn.Close()
	require.Empty(t, reported)
}

func TestPoolQueryReportsDiscardError(t *testing.T) {
	previous := errorHandler.Load()
	t.Cleanup(func() { errorHandler.Store(previous) })
	reported := make(chan error, 2)
	SetErrorHandler(func(err error) { reported <- err })

	closeErr := errors.New("discard failed")
	p := &Pool{
		dialFn: func() (connWithContext, error) {
			return cleanupTestConn{
				do:       func(string) (any, error) { return "PONG", nil },
				closeErr: closeErr,
			}, nil
		},
	}
	reply, err := commandOnBorrowed(p, "PING")
	require.NoError(t, err)
	require.Equal(t, "PONG", reply)
	require.Zero(t, p.ActiveCount())
	require.Len(t, reported, 1)
	require.ErrorIs(t, <-reported, closeErr)
}

func TestClusterDiscardsConnectionOnModeError(t *testing.T) {
	modeErr := Error("ERR mode failed")
	p := &Pool{
		MaxIdle: 1,
		dialFn: func() (connWithContext, error) {
			return cleanupTestConn{do: func(string) (any, error) { return nil, modeErr }}, nil
		},
	}
	t.Cleanup(func() { require.NoError(t, p.Close()) })
	cluster := &Cluster{CreatePool: func(string, ...DialOption) (*Pool, error) { return p, nil }}
	conn, err := cluster.getNodeConn("host:6379", false, true)
	require.ErrorIs(t, err, modeErr)
	require.Nil(t, conn)
	require.Zero(t, p.ActiveCount())

	bound := &clusterConn{rc: p.GetQuery().c, readOnly: true}
	require.ErrorIs(t, bound.Close(), modeErr)
	require.Zero(t, p.ActiveCount())
}
