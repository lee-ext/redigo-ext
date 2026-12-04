package redigox

import (
	"context"
	"io"
	"testing"

	"github.com/stretchr/testify/require"
)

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
	_, err = sub.ReceiveWithContext(canceled)
	require.ErrorIs(t, err, context.Canceled)

	event, err = sub.ReceiveWithContext(t.Context())
	require.NoError(t, err)
	require.Equal(t, PubSubPong{Data: "ready"}, event)
	require.Equal(t, "pong", event.PubSubKind())

	event, err = sub.Receive()
	require.NoError(t, err)
	require.Equal(t, PubSubMsg{Channel: "orders", Data: []byte("42")}, event)
	require.Equal(t, "message", event.PubSubKind())

	event, err = sub.ReceiveWithContext(t.Context())
	require.NoError(t, err)
	require.Equal(t, PubSubMsg{Data: []byte("43")}, event)
	require.Equal(t, "message", event.PubSubKind())

	number, err := event.(PubSubMsg).Get[int64]()
	require.NoError(t, err)
	require.Equal(t, int64(43), number)
}
