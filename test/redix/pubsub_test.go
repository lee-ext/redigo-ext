//go:build redix_whitebox

package redix

import (
	"bytes"
	"context"
	"io"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestQueryConnRejectsSubscriptionCommands(t *testing.T) {
	for _, tt := range []struct {
		name     string
		protocol Protocol
		hello    string
	}{
		{name: "RESP2", protocol: RESP2},
		{name: "RESP3", protocol: RESP3, hello: "%1\r\n+proto\r\n:3\r\n"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var written bytes.Buffer
			query, err := Dial("tcp", "", DialProtocol(tt.protocol), dialTestConn(tt.hello+"$2\r\nok\r\n", &written))
			require.NoError(t, err)
			t.Cleanup(query.Close)
			written.Reset()

			for _, command := range []string{"SUBSCRIBE", "psubscribe", "SSubscribe", "unsubscribe", "PUnsubscribe", "SUNSUBSCRIBE"} {
				require.ErrorIs(t, query.Cmd(command, "a", "b").Err(), errPubSubCommand, command)
				require.ErrorIs(t, query.CmdWithCtx(t.Context(), command, "a", "b").Err(), errPubSubCommand, command)
				require.ErrorIs(t, query.Send(command, "a", "b"), errPubSubCommand, command)
			}
			require.NoError(t, query.Flush())
			require.Empty(t, written.String())
			value, present, err := query.Cmd("GET", "key").Get[string]()
			require.NoError(t, err)
			require.True(t, present)
			require.Equal(t, "ok", value)
			require.Equal(t, "*2\r\n$3\r\nGET\r\n$3\r\nkey\r\n", written.String())
		})
	}
}

func TestPubSubReceiveEvents(t *testing.T) {
	const events = "*3\r\n+subscribe\r\n+orders\r\n:1\r\n" +
		"*2\r\n+pong\r\n+ready\r\n" +
		"*3\r\n+message\r\n+orders\r\n$2\r\n42\r\n" +
		"*4\r\n+pmessage\r\n$0\r\n\r\n$0\r\n\r\n$2\r\n43\r\n"
	conn, err := dial("tcp", "", dialTestConn(events, io.Discard))
	require.NoError(t, err)
	sub := PubSubConn{c: conn}
	defer sub.Close()
	event, err := sub.Receive()
	require.NoError(t, err)
	require.Equal(t, Subscribe{Action: "subscribe", Channel: "orders", Count: 1}, event)
	require.Equal(t, "subscribe", event.PubSubKind())

	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = sub.ReceiveWithCtx(canceled)
	require.ErrorIs(t, err, context.Canceled)

	event, err = sub.ReceiveWithCtx(t.Context())
	require.NoError(t, err)
	require.Equal(t, PubSubPong{Data: "ready"}, event)
	require.Equal(t, "pong", event.PubSubKind())

	event, err = sub.Receive()
	require.NoError(t, err)
	require.Equal(t, PubSubMsg{Channel: "orders", Data: []byte("42")}, event)
	require.Equal(t, "message", event.PubSubKind())

	event, err = sub.ReceiveWithCtx(t.Context())
	require.NoError(t, err)
	require.Equal(t, PubSubMsg{Data: []byte("43")}, event)
	require.Equal(t, "message", event.PubSubKind())

	number, err := event.(PubSubMsg).Get[int64]()
	require.NoError(t, err)
	require.Equal(t, int64(43), number)
}
