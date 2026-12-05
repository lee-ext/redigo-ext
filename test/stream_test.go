package test

import (
	"context"
	"crypto/rand"
	"testing"
	"time"

	"github.com/gomodule/redigo/redigox"
	"github.com/stretchr/testify/require"
)

func TestStream(t *testing.T) {
	pool := integrationPool(t, redigox.RESP3)
	key := "redigo:test:stream:" + rand.Text()
	t.Cleanup(func() {
		conn := pool.GetQuery()
		defer conn.Close()
		require.NoError(t, conn.Cmd("DEL", key).Err())
	})
	stream := pool.GetStream()
	defer stream.Close()

	const group = "workers"
	require.NoError(t, stream.CreateGroup(key, group, "0", true))
	id, err := stream.Add(key, "*", "user_id", int64(42), "payload", []byte{0, 255})
	require.NoError(t, err)
	require.NotEmpty(t, id)

	messages, err := stream.Range(key, "-", "+", 1)
	require.NoError(t, err)
	require.Len(t, messages, 1)
	require.Equal(t, id, messages[0].ID)
	userID, present, err := messages[0].GetField[int64]("user_id")
	require.NoError(t, err)
	require.True(t, present)
	require.EqualValues(t, 42, userID)
	payload, present, err := messages[0].GetField[[]byte]("payload")
	require.NoError(t, err)
	require.True(t, present)
	require.Equal(t, []byte{0, 255}, payload)

	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	batches, err := stream.ReadWithCtx(ctx, 1, 0, redigox.StreamCursor{Key: key, ID: "0"})
	require.NoError(t, err)
	require.Equal(t, []redigox.StreamBatch{{Name: key, Messages: messages}}, batches)

	batches, err = stream.ReadGroupWithCtx(ctx, group, "worker-1", 1, 0,
		redigox.StreamCursor{Key: key, ID: ">"})
	require.NoError(t, err)
	require.Equal(t, []redigox.StreamBatch{{Name: key, Messages: messages}}, batches)
	count, err := stream.Ack(key, group, id)
	require.NoError(t, err)
	require.EqualValues(t, 1, count)
	count, err = stream.Ack(key, group, id)
	require.NoError(t, err)
	require.Zero(t, count)
}
