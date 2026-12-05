//go:build redix_whitebox

package redix

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"math"
	"net"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestDialProtocol(t *testing.T) {
	for _, options := range [][]DialOption{nil, {DialProtocol(RESP2)}} {
		var written bytes.Buffer
		query, err := Dial("tcp", "", append(options, dialTestConn("+PONG\r\n", &written))...)
		require.NoError(t, err)
		t.Cleanup(query.Close)
		pong, present, err := query.Cmd("PING").Get[string]()
		require.NoError(t, err)
		require.True(t, present)
		require.Equal(t, "PONG", pong)
		require.Equal(t, "*1\r\n$4\r\nPING\r\n", written.String())
	}

	called := false
	dial := DialNetDial(func(_, _ string) (net.Conn, error) {
		called = true
		return nil, errors.New("unexpected network dial")
	})
	_, err := Dial("tcp", "", dial, DialProtocol(4))
	require.ErrorContains(t, err, "invalid RESP version 4")
	require.False(t, called)
}

func TestRESP2Bounds(t *testing.T) {
	reader := bufio.NewReader(strings.NewReader(":-9223372036854775808\r\n:9223372036854775807\r\n:9223372036854775808\r\n:abc\r\n"))
	for _, want := range []int64{math.MinInt64, math.MaxInt64} {
		value, err := readRESP2(reader)
		require.NoError(t, err)
		number, err := value.ToInt64()
		require.NoError(t, err)
		require.Equal(t, want, number)
	}
	for _, wantErr := range []error{strconv.ErrRange, strconv.ErrSyntax} {
		result := receivedResult(readRESP2(reader))
		require.NoError(t, result.Err())
		_, _, err := result.Get[int64]()
		require.ErrorIs(t, err, wantErr)
	}
	for _, wire := range []string{
		"$999999999999999999999\r\n",
		"$1000000000\r\nx",
		"*1000000000\r\n:1\r\n",
		strings.Repeat("*1\r\n", maxRESPDepth+1) + ":1\r\n",
		"#t\r\n",
	} {
		_, err := readRESP2(bufio.NewReader(strings.NewReader(wire)))
		require.Error(t, err)
	}
}

func TestRESP2ResultPreservesWireBytes(t *testing.T) {
	const first = "*3\r\n:00042\r\n$5\r\na\r\nbc\r\n$-1\r\n"
	c, err := Dial("tcp", "", dialTestConn(first+"+PONG\r\n", io.Discard))
	require.NoError(t, err)
	t.Cleanup(c.Close)
	result := c.Cmd("MGET", "x", "y", "z")
	value, present, err := result.Get[Value]()
	require.NoError(t, err)
	require.True(t, present)
	require.Equal(t, first, string(value.raw))
	array, err := value.AsArray()
	require.NoError(t, err)
	text, err := array.at(1).ToString()
	require.NoError(t, err)
	require.Equal(t, "a\r\nbc", text)
	text, present, err = c.Cmd("PING").Get[string]()
	require.NoError(t, err)
	require.True(t, present)
	require.Equal(t, "PONG", text)
}
