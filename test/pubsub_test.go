package test

import (
	"context"
	"crypto/rand"
	"testing"
	"time"

	"github.com/gomodule/redigo/redigox"
	"github.com/stretchr/testify/require"
)

func TestPubSub(t *testing.T) {
	pool := integrationPool(t)
	prefix := "redigo:test:pubsub:" + rand.Text() + ":"
	channel, pattern := prefix+"direct", prefix+"events:*"
	patternChannel := prefix + "events:order"

	sub := pool.GetPubSub()
	defer sub.Close()
	publisher := pool.GetQuery()
	defer publisher.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	receive := func(want redigox.PubSubEvent) {
		t.Helper()
		event, err := sub.ReceiveWithContext(ctx)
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
	receive(redigox.Subscribe{Action: "subscribe", Channel: channel, Count: 1})
	require.NoError(t, sub.PSubscribe(pattern))
	receive(redigox.Subscribe{Action: "psubscribe", Channel: pattern, Count: 2})

	directPayload := []byte{0, 255}
	publish(channel, directPayload, 1)
	msg, err := sub.Receive()
	require.NoError(t, err)
	require.Equal(t, redigox.PubSubMsg{Channel: channel, Data: directPayload}, msg)
	require.Equal(t, "message", msg.PubSubKind())
	patternPayload := []byte("created")
	publish(patternChannel, patternPayload, 1)
	msg, err = sub.ReceiveWithContext(ctx)
	require.NoError(t, err)
	require.IsType(t, redigox.PubSubMsg{}, msg)
	patternMsg := msg.(redigox.PubSubMsg)
	require.Equal(t, "pmessage", patternMsg.PubSubKind())
	require.Equal(t, patternChannel, patternMsg.Channel)
	require.Equal(t, pattern, patternMsg.Pattern)
	require.Equal(t, patternPayload, patternMsg.Data)

	require.NoError(t, sub.Ping("ready"))
	receive(redigox.PubSubPong{Data: "ready"})
	require.NoError(t, sub.Unsubscribe(channel))
	receive(redigox.Subscribe{Action: "unsubscribe", Channel: channel, Count: 1})
	require.NoError(t, sub.PUnsubscribe(pattern))
	receive(redigox.Subscribe{Action: "punsubscribe", Channel: pattern, Count: 0})
	publish(channel, directPayload, 0)
	publish(patternChannel, patternPayload, 0)
}
