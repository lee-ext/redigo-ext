package redigox

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
)

type cleanupTestConn struct {
	Conn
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
	conn := WrapQueryConn(cleanupTestConn{
		do: func(command string) (any, error) {
			if command == "FAIL" {
				return nil, commandErr
			}
			return "PONG", nil
		},
		closeErr: closeErr,
	})
	pong, present, err := conn.OnceCmd("PING").Get[string]()
	require.NoError(t, err)
	require.True(t, present)
	require.Equal(t, "PONG", pong)
	_, _, err = conn.OnceCmd("FAIL").Get[string]()
	require.ErrorIs(t, err, commandErr)
	conn.Close()
	require.Len(t, reported, 3)
	for range 3 {
		require.ErrorIs(t, <-reported, closeErr)
	}

	SetErrorHandler(nil)
	conn.Close()
	require.Empty(t, reported)
}

func TestPoolDoReportsDiscardError(t *testing.T) {
	previous := errorHandler.Load()
	t.Cleanup(func() { errorHandler.Store(previous) })
	reported := make(chan error, 2)
	SetErrorHandler(func(err error) { reported <- err })

	closeErr := errors.New("discard failed")
	p := &Pool{
		Dial: func() (Conn, error) {
			return cleanupTestConn{
				do:       func(string) (any, error) { return "PONG", nil },
				closeErr: closeErr,
			}, nil
		},
	}
	reply, err := p.Do("PING")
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
		Dial: func() (Conn, error) {
			return cleanupTestConn{do: func(string) (any, error) { return nil, modeErr }}, nil
		},
	}
	t.Cleanup(func() { require.NoError(t, p.Close()) })
	cluster := &Cluster{CreatePool: func(string, ...DialOption) (*Pool, error) { return p, nil }}
	conn, err := cluster.getNodeConn("host:6379", false, true)
	require.ErrorIs(t, err, modeErr)
	require.Nil(t, conn)
	require.Zero(t, p.ActiveCount())

	bound := &ClusterConn{rc: p.GetQuery().Raw(), readOnly: true}
	require.ErrorIs(t, bound.Close(), modeErr)
	require.Zero(t, p.ActiveCount())
}
