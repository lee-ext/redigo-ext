package test

import (
	"context"
	"testing"

	"github.com/lee-ext/redigo-ext/redix"
	"github.com/stretchr/testify/require"
)

func TestStream(t *testing.T) {
	pool := integrationPool(t, redix.RESP3)
	key := integrationKey("stream")
	t.Cleanup(func() {
		conn := pool.GetCmd()
		defer conn.Close()
		require.NoError(t, conn.Cmd("DEL", key).Err())
	})
	ctx, cancel := context.WithTimeout(t.Context(), integrationTimeout)
	defer cancel()
	stream, err := pool.GetStreamWithCtx(ctx)
	require.NoError(t, err)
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

	query := pool.GetCmd()
	defer query.Close()
	byID, err := query.XRange(key, "-", "+").Exec().GetMap[string, redix.Value]()
	require.NoError(t, err)
	require.Equal(t, redix.KindArray, byID[id].Kind())
	metadata, err := query.XInfo("STREAM", key).Exec().MGetT2[string, redix.Value]()
	require.NoError(t, err)
	require.NotEmpty(t, metadata)

	batches, err := stream.Read(1, 0, redix.StreamCursor{Key: key, ID: "0"})
	require.NoError(t, err)
	require.Equal(t, []redix.StreamBatch{{Name: key, Messages: messages}}, batches)

	batches, err = stream.ReadGroup(group, "worker-1", 1, 0,
		redix.StreamCursor{Key: key, ID: ">"})
	require.NoError(t, err)
	require.Equal(t, []redix.StreamBatch{{Name: key, Messages: messages}}, batches)
	count, err := stream.Ack(key, group, id)
	require.NoError(t, err)
	require.EqualValues(t, 1, count)
	count, err = stream.Ack(key, group, id)
	require.NoError(t, err)
	require.Zero(t, count)
}
