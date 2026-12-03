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
	pool := integrationPool(t)
	key := "redigo:test:stream:" + rand.Text()
	t.Cleanup(func() {
		_, err := pool.Do("DEL", key)
		require.NoError(t, err)
		remaining, present, err := pool.GetQuery().OnceCmd("EXISTS", key).Get[int64]()
		require.NoError(t, err)
		require.True(t, present)
		require.Zero(t, remaining)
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
	options := redigox.StreamReadOptions{Count: 1}
	batches, err := stream.ReadWithContext(ctx, options, redigox.StreamCursor{Key: key, ID: "0"})
	require.NoError(t, err)
	require.Equal(t, []redigox.StreamRes{{Name: key, Messages: messages}}, batches)

	batches, err = stream.ReadGroupWithContext(ctx, group, "worker-1", options,
		redigox.StreamCursor{Key: key, ID: ">"})
	require.NoError(t, err)
	require.Equal(t, []redigox.StreamRes{{Name: key, Messages: messages}}, batches)
	count, err := stream.Ack(key, group, id)
	require.NoError(t, err)
	require.EqualValues(t, 1, count)
	count, err = stream.Ack(key, group, id)
	require.NoError(t, err)
	require.Zero(t, count)
}
