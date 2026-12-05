package test

import (
	"os"
	"testing"
	"time"

	"github.com/gomodule/redigo/redigox"
	"github.com/stretchr/testify/require"
)

func integrationPool(t *testing.T, protocol redigox.Protocol) *redigox.Pool {
	t.Helper()
	username := os.Getenv("REDIGOX_TEST_USERNAME")
	password := os.Getenv("REDIGOX_TEST_PASSWORD")
	if username == "" && password == "" {
		t.Skip("set REDIGOX_TEST_USERNAME and REDIGOX_TEST_PASSWORD to run integration tests")
	}
	require.NotEmpty(t, username, "REDIGOX_TEST_USERNAME")
	require.NotEmpty(t, password, "REDIGOX_TEST_PASSWORD")

	pool, err := redigox.DialPool("tcp", "127.0.0.1:6379",
		redigox.DialUsername(username),
		redigox.DialPassword(password),
		redigox.DialConnectTimeout(3*time.Second),
		redigox.DialReadTimeout(3*time.Second),
		redigox.DialWriteTimeout(3*time.Second),
		redigox.DialProtocol(protocol),
	)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, pool.Close()) })
	return pool
}
