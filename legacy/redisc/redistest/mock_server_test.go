//go:build ignore

package redistest

// Legacy: original redisc source, retained after migration to redigox.
//
// package redistest
//
// import (
// 	"testing"
//
// 	"github.com/gomodule/redigo/redigox"
// 	"github.com/stretchr/testify/assert"
// 	"github.com/stretchr/testify/require"
// )
//
// func TestMockServer(t *testing.T) {
// 	s := StartMockServer(t, func(cmd string, args ...string) any {
// 		return cmd
// 	})
// 	defer s.Close()
//
// 	c, err := redigox.Dial("tcp", s.Addr)
// 	require.NoError(t, err, "Dial")
//
// 	defer func() { _ = c.Close() }()
// 	reply, err := c.Do("ECHO", "a")
// 	require.NoError(t, err, "ECHO")
// 	v, err := redigox.String(reply)
// 	require.NoError(t, err, "ECHO")
// 	assert.Equal(t, "ECHO", v, "Should return the command name")
// }
