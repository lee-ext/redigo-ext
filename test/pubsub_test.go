package test

import (
	"context"
	"strconv"
	"testing"

	"github.com/lee-ext/redigo-ext/redix"
	"github.com/stretchr/testify/require"
)

func TestPubSub(t *testing.T) {
	pool := integrationPool(t, redix.RESP3)
	prefix := integrationKey("pubsub") + ":"
	channel, pattern := prefix+"direct", prefix+"events:*"
	patternChannel := prefix + "events:order"

	ctx, cancel := context.WithTimeout(t.Context(), integrationTimeout)
	defer cancel()
	sub, err := pool.GetPubSubWithCtx(ctx)
	require.NoError(t, err)
	defer sub.Close()
	publisher := pool.GetCmd()
	defer publisher.Close()
	receive := func(want redix.PubSubEvent) {
		t.Helper()
		event, err := sub.Receive()
		require.NoError(t, err)
		require.Equal(t, want, event)
		require.Equal(t, want.PubSubKind(), event.PubSubKind())
	}
	publish := func(channel string, payload []byte, want int64) {
		t.Helper()
		count, present, err := publisher.Cmd("PUBLISH", channel, payload).Get[int64]()
		require.NoError(t, err)
		require.True(t, present)
		require.Equal(t, want, count)
	}

	require.NoError(t, sub.Subscribe(channel))
	receive(redix.Subscribe{Action: "subscribe", Channel: channel, Count: 1})
	require.NoError(t, sub.PSubscribe(pattern))
	receive(redix.Subscribe{Action: "psubscribe", Channel: pattern, Count: 2})

	directPayload := []byte{0, 255}
	publish(channel, directPayload, 1)
	msg, err := sub.Receive()
	require.NoError(t, err)
	require.Equal(t, redix.PubSubMsg{Channel: channel, Data: directPayload}, msg)
	require.Equal(t, "message", msg.PubSubKind())
	data, err := msg.(redix.PubSubMsg).Get[[]byte]()
	require.NoError(t, err)
	require.Equal(t, directPayload, data)

	patternPayload := []byte("created")
	publish(patternChannel, patternPayload, 1)
	msg, err = sub.Receive()
	require.NoError(t, err)
	require.Equal(t, redix.PubSubMsg{Channel: patternChannel, Pattern: pattern, Data: patternPayload}, msg)
	require.Equal(t, "message", msg.PubSubKind())
	text, err := msg.(redix.PubSubMsg).Get[string]()
	require.NoError(t, err)
	require.Equal(t, "created", text)
	_, err = msg.(redix.PubSubMsg).Get[int64]()
	require.ErrorIs(t, err, strconv.ErrSyntax)

	require.NoError(t, sub.Ping("ready"))
	receive(redix.PubSubPong{Data: "ready"})
	require.NoError(t, sub.Unsubscribe(channel))
	receive(redix.Subscribe{Action: "unsubscribe", Channel: channel, Count: 1})
	require.NoError(t, sub.PUnsubscribe(pattern))
	receive(redix.Subscribe{Action: "punsubscribe", Channel: pattern, Count: 0})
	publish(channel, directPayload, 0)
	publish(patternChannel, patternPayload, 0)

	// Leave an active subscription for the pool to remove when returning the connection.
	require.NoError(t, sub.Subscribe(channel))
	receive(redix.Subscribe{Action: "subscribe", Channel: channel, Count: 1})
	sub.Close()
	reused := pool.GetCmd()
	defer reused.Close()
	pong, present, err := reused.Cmd("PING").Get[string]()
	require.NoError(t, err)
	require.True(t, present)
	require.Equal(t, "PONG", pong)
	publish(channel, directPayload, 0)
}
