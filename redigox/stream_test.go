package redigox_test

import (
	"context"
	"testing"
	"time"

	"github.com/gomodule/redigo/redigox"
	"github.com/stretchr/testify/require"
)

func TestStreamMessageFields(t *testing.T) {
	fields := []any{"field", []byte("value"), []byte("field"), []byte{}, []byte{0, 255}, nil}
	reply := []any{"stream", []any{[]any{"1-0", fields}}}
	stream, err := redigox.Stream(reply)
	require.NoError(t, err)
	require.Equal(t, []redigox.StreamMsg{{
		ID: "1-0",
		Fields: []redigox.T2[string, []byte]{
			{V0: "field", V1: []byte("value")},
			{V0: "field", V1: []byte{}},
			{V0: "\x00\xff"},
		},
	}}, stream.Messages)

	fields[1] = int64(1)
	_, err = redigox.Stream(reply)
	require.ErrorContains(t, err, "redigox: stream message field 0 value")
}

func TestStreamGetField(t *testing.T) {
	msg := redigox.StreamMsg{Fields: []redigox.T2[string, []byte]{
		{V0: "user_id", V1: []byte("42")},
		{V0: "user_id", V1: []byte("99")},
		{V0: "empty", V1: []byte{}},
		{V0: "null"},
		{V0: "name", V1: []byte("Lee")},
	}}

	id, present, err := msg.GetField[int64]("user_id")
	require.NoError(t, err)
	require.True(t, present)
	require.EqualValues(t, 42, id)

	empty, present, err := msg.GetField[[]byte]("empty")
	require.NoError(t, err)
	require.True(t, present)
	require.Equal(t, []byte{}, empty)

	for _, name := range []string{"missing", "null"} {
		value, present, err := msg.GetField[string](name)
		require.NoError(t, err)
		require.False(t, present)
		require.Empty(t, value)
	}

	id, present, err = msg.GetField[int64]("name")
	require.ErrorContains(t, err, `stream field "name"`)
	require.False(t, present)
	require.Zero(t, id)
}

func TestStreamConn(t *testing.T) {
	admin, err := redigox.DialDefaultServer()
	require.NoError(t, err)
	t.Cleanup(redigox.WrapQueryConn(admin).Close)

	addr, err := redigox.DefaultServerAddr()
	require.NoError(t, err)
	raw, err := redigox.Dial("tcp", addr)
	require.NoError(t, err)
	stream := redigox.WrapStreamConn(raw)
	defer stream.Close()
	const key = "stream-api-test"
	t.Cleanup(func() {
		_, err := admin.Do("DEL", key)
		require.NoError(t, err)
	})

	_, err = stream.Add(key, "*", "field")
	var serverErr redigox.Error
	require.ErrorAs(t, err, &serverErr)

	id, err := stream.Add(key, "*", []byte("field"), []byte{0, 255})
	require.NoError(t, err)
	want := []redigox.StreamMsg{{ID: id, Fields: []redigox.T2[string, []byte]{
		{V0: "field", V1: []byte{0, 255}},
	}}}
	messages, err := stream.Range(key, "-", "+", 1)
	require.NoError(t, err)
	require.Equal(t, want, messages)

	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	canceled, cancelRead := context.WithCancel(ctx)
	cancelRead()
	_, err = stream.ReadWithContext(canceled, redigox.StreamReadOptions{}, redigox.StreamCursor{Key: key, ID: "0"})
	require.ErrorIs(t, err, context.Canceled)

	batches, err := stream.Read(redigox.StreamReadOptions{}, redigox.StreamCursor{Key: key, ID: "0"})
	require.NoError(t, err)
	require.Equal(t, []redigox.StreamRes{{Name: key, Messages: want}}, batches)

	batches, err = stream.ReadWithContext(ctx, redigox.StreamReadOptions{Block: 20 * time.Millisecond},
		redigox.StreamCursor{Key: key, ID: id})
	require.NoError(t, err)
	require.Nil(t, batches)

	// Redis returns a null field list when reading a deleted pending entry.
	require.NoError(t, stream.CreateGroup(key, "workers", "0", false))
	_, err = stream.ReadGroup("workers", "worker-1", redigox.StreamReadOptions{},
		redigox.StreamCursor{Key: key, ID: ">"})
	require.NoError(t, err)
	_, err = admin.Do("XDEL", key, id)
	require.NoError(t, err)
	batches, err = stream.ReadGroupWithContext(ctx, "workers", "worker-1", redigox.StreamReadOptions{},
		redigox.StreamCursor{Key: key, ID: "0"})
	require.NoError(t, err)
	require.Equal(t, []redigox.StreamRes{{Name: key, Messages: []redigox.StreamMsg{{ID: id}}}}, batches)
}
