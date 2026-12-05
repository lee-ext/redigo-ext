package test

import (
	"testing"

	"github.com/lee-ext/redigo-ext/redix"
	"github.com/lee-ext/redigo-ext/test/redisfixture"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestMockServer(t *testing.T) {
	s := redisfixture.StartMockServer(t, func(cmd string, args ...string) any {
		return cmd
	})
	defer s.Close()

	c, err := redix.Dial("tcp", s.Addr)
	require.NoError(t, err, "Dial")

	defer c.Close()
	v, present, err := c.Cmd("ECHO", "a").Get[string]()
	require.True(t, present)
	require.NoError(t, err, "ECHO")
	assert.Equal(t, "ECHO", v, "Should return the command name")
}
