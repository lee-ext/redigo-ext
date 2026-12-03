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
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	receive := func(want redigox.PubSubEvent) {
		t.Helper()
		event, err := sub.Receive(ctx)
		require.NoError(t, err)
		require.Equal(t, want, event)
	}
	publish := func(channel string, payload []byte, want int64) {
		t.Helper()
		count, present, err := pool.GetQuery().OnceCmd("PUBLISH", channel, payload).Get[int64]()
		require.NoError(t, err)
		require.True(t, present)
		require.Equal(t, want, count)
	}

	require.NoError(t, sub.Subscribe(channel))
	receive(redigox.Subscription{Kind: "subscribe", Channel: channel, Count: 1})
	require.NoError(t, sub.PSubscribe(pattern))
	receive(redigox.Subscription{Kind: "psubscribe", Channel: pattern, Count: 2})

	directPayload := []byte{0, 255}
	publish(channel, directPayload, 1)
	receive(redigox.Message{Channel: channel, Data: directPayload})
	patternPayload := []byte("created")
	publish(patternChannel, patternPayload, 1)
	receive(redigox.Message{Channel: patternChannel, Pattern: pattern, Data: patternPayload})

	require.NoError(t, sub.Ping("ready"))
	receive(redigox.Pong{Data: "ready"})
	require.NoError(t, sub.Unsubscribe(channel))
	receive(redigox.Subscription{Kind: "unsubscribe", Channel: channel, Count: 1})
	require.NoError(t, sub.PUnsubscribe(pattern))
	receive(redigox.Subscription{Kind: "punsubscribe", Channel: pattern, Count: 0})
	publish(channel, directPayload, 0)
	publish(patternChannel, patternPayload, 0)
}
