package redigox

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestStreamMessageFields(t *testing.T) {
	fields := []any{"field", []byte("value"), []byte("field"), []byte{}, []byte{0, 255}, nil}
	reply := []any{"stream", []any{[]any{"1-0", fields}}}
	stream, err := streamReply(testData(reply))
	require.NoError(t, err)
	require.Equal(t, []StreamMsg{{
		ID: "1-0",
		Fields: []T2[string, []byte]{
			{V0: "field", V1: []byte("value")},
			{V0: "field", V1: []byte{}},
			{V0: "\x00\xff"},
		},
	}}, stream.Messages)

	fields[1] = []any{int64(1)}
	_, err = streamReply(testData(reply))
	require.ErrorContains(t, err, "redigox: stream message field 0 value")
}

func TestStreamGetField(t *testing.T) {
	msg := StreamMsg{Fields: []T2[string, []byte]{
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

func TestRESP3StreamReply(t *testing.T) {
	connection, err := DialDefaultServer()
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, connection.Close()) })
	c := connection.(*conn)
	require.NoError(t, c.conn.SetReadDeadline(time.Now().Add(3*time.Second)))

	const key = "resp3:stream:reply"
	require.NoError(t, c.Send("HELLO", 3))
	require.NoError(t, c.Send("XADD", key, "1-0", "field", "value"))
	require.NoError(t, c.Send("XREAD", "STREAMS", key, "0"))
	require.NoError(t, c.Send("DEL", key))
	require.NoError(t, c.Flush())

	_, err = readRESP3(c.br) // HELLO
	require.NoError(t, err)
	_, err = readRESP3(c.br) // XADD
	require.NoError(t, err)
	reply, err := readRESP3(c.br)
	require.NoError(t, err)
	require.Equal(t, KindMap, reply.Kind())
	items, err := reply.AsArray()
	require.NoError(t, err)
	batches, err := decodeStreamItems(items, "reply", streamReply)
	require.NoError(t, err)
	require.Equal(t, []StreamBatch{{Name: key, Messages: []StreamMsg{{
		ID:     "1-0",
		Fields: []T2[string, []byte]{{V0: "field", V1: []byte("value")}},
	}}}}, batches)
	_, err = readRESP3(c.br) // DEL
	require.NoError(t, err)
}

type streamRESP3Conn struct{ *conn }

func (c streamRESP3Conn) Do(cmd string, args ...any) (Value, error) {
	if err := c.writeCommand(cmd, args); err != nil {
		return Value{}, err
	}
	if err := c.bw.Flush(); err != nil {
		return Value{}, err
	}
	reply, err := readRESP3(c.br)
	if err == nil {
		err = reply.serverError()
	}
	return reply, err
}

func TestStreamManagement(t *testing.T) {
	for _, protocol := range []string{"RESP2", "RESP3"} {
		t.Run(protocol, func(t *testing.T) {
			raw, err := DialDefaultServer(DialReadTimeout(3 * time.Second))
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, raw.Close()) })
			if protocol == "RESP3" {
				c := raw.(*conn)
				require.NoError(t, c.conn.SetReadDeadline(time.Now().Add(3*time.Second)))
				raw = streamRESP3Conn{c}
				hello, err := raw.Do("HELLO", 3)
				require.NoError(t, err)
				require.Equal(t, KindMap, hello.Kind())
			}
			stream := wrapStreamConn(raw)
			const key, group = "test:stream:management", "workers"
			t.Cleanup(func() {
				_, err := raw.Do("DEL", key)
				require.NoError(t, err)
			})
			require.NoError(t, stream.CreateGroup(key, group, "0", true))
			info, err := stream.Info(key)
			require.NoError(t, err)
			require.Nil(t, info.FirstEntry)
			require.Nil(t, info.LastEntry)
			pending, err := stream.Pending(key, group)
			require.NoError(t, err)
			require.Equal(t, StreamPending{}, pending)

			_, err = stream.Add(key, "1-0", "item", "first")
			require.NoError(t, err)
			_, err = stream.Add(key, "2-0", "item", "second")
			require.NoError(t, err)
			_, err = raw.Do("XREADGROUP", "GROUP", group, "worker-1", "STREAMS", key, ">")
			require.NoError(t, err)

			pending, err = stream.Pending(key, group)
			require.NoError(t, err)
			require.Equal(t, StreamPending{
				Count: 2, MinId: "1-0", MaxId: "2-0",
				Consumers: []T2[string, int64]{{V0: "worker-1", V1: 2}},
			}, pending)
			entries, err := stream.PendingEntries(key, group, "-", "+", 10, 0, "worker-1")
			require.NoError(t, err)
			require.Len(t, entries, 2)
			require.Equal(t, "1-0", entries[0].Id)
			require.Equal(t, "worker-1", entries[0].Consumer)
			require.GreaterOrEqual(t, entries[0].Idle, int64(0))
			require.EqualValues(t, 1, entries[0].Deliveries)
			entries, err = stream.PendingEntries(key, group, "-", "+", 10, time.Hour, "")
			require.NoError(t, err)
			require.Empty(t, entries)

			info, err = stream.Info(key)
			require.NoError(t, err)
			require.EqualValues(t, 2, info.Length)
			require.Positive(t, info.RadixTreeKeys)
			require.Positive(t, info.RadixTreeNodes)
			require.Equal(t, "2-0", info.LastGeneratedId)
			require.EqualValues(t, 1, info.Groups)
			require.NotNil(t, info.FirstEntry)
			require.NotNil(t, info.LastEntry)
			require.Equal(t, "1-0", info.FirstEntry.ID)
			require.Equal(t, "2-0", info.LastEntry.ID)
			groups, err := stream.Groups(key)
			require.NoError(t, err)
			require.Len(t, groups, 1)
			require.Equal(t, group, groups[0].Name)
			require.EqualValues(t, 2, groups[0].Pending)
			require.Equal(t, "2-0", groups[0].LastDeliveredId)
			consumers, err := stream.Consumers(key, group)
			require.NoError(t, err)
			require.Len(t, consumers, 1)
			require.Equal(t, "worker-1", consumers[0].Name)
			require.EqualValues(t, 2, consumers[0].Pending)

			claimed, err := stream.AutoClaim(key, group, "worker-2", 0, "0-0", 1)
			require.NoError(t, err)
			require.Equal(t, "2-0", claimed.NextId)
			require.Equal(t, []StreamMsg{*info.FirstEntry}, claimed.Entries)
			ids, err := stream.AutoClaimIds(key, group, "worker-2", 0, claimed.NextId, 0)
			require.NoError(t, err)
			require.Equal(t, "0-0", ids.NextId)
			require.Equal(t, []string{"2-0"}, ids.Entries)
			entries, err = stream.PendingEntries(key, group, "-", "+", 10, 0, "worker-2")
			require.NoError(t, err)
			require.Len(t, entries, 2)
			require.EqualValues(t, 2, entries[0].Deliveries)
			require.EqualValues(t, 1, entries[1].Deliveries)

			_, err = raw.Do("XDEL", key, "2-0")
			require.NoError(t, err)
			ids, err = stream.AutoClaimIds(key, group, "worker-2", 0, "2-0", 1)
			require.NoError(t, err)
			require.Empty(t, ids.Entries)
			require.Equal(t, []string{"2-0"}, ids.DeletedIds)
		})
	}
}

func TestStreamConn(t *testing.T) {
	admin, err := DialDefaultServer()
	require.NoError(t, err)
	t.Cleanup(wrapQueryConn(admin).Close)

	addr, err := DefaultServerAddr()
	require.NoError(t, err)
	raw, err := dial("tcp", addr)
	require.NoError(t, err)
	stream := wrapStreamConn(raw)
	defer stream.Close()
	const key = "stream-api-test"
	t.Cleanup(func() {
		_, err := admin.Do("DEL", key)
		require.NoError(t, err)
	})

	_, err = stream.Add(key, "*", "field")
	var serverErr Error
	require.ErrorAs(t, err, &serverErr)

	id, err := stream.Add(key, "*", []byte("field"), []byte{0, 255})
	require.NoError(t, err)
	want := []StreamMsg{{ID: id, Fields: []T2[string, []byte]{
		{V0: "field", V1: []byte{0, 255}},
	}}}
	messages, err := stream.Range(key, "-", "+", 1)
	require.NoError(t, err)
	require.Equal(t, want, messages)

	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	canceled, cancelRead := context.WithCancel(ctx)
	cancelRead()
	_, err = stream.ReadWithCtx(canceled, 0, 0, StreamCursor{Key: key, ID: "0"})
	require.ErrorIs(t, err, context.Canceled)

	batches, err := stream.Read(0, 0, StreamCursor{Key: key, ID: "0"})
	require.NoError(t, err)
	require.Equal(t, []StreamBatch{{Name: key, Messages: want}}, batches)

	batches, err = stream.ReadWithCtx(ctx, 0, 20*time.Millisecond,
		StreamCursor{Key: key, ID: id})
	require.NoError(t, err)
	require.Nil(t, batches)

	// Redis returns a null field list when reading a deleted pending entry.
	require.NoError(t, stream.CreateGroup(key, "workers", "0", false))
	_, err = stream.ReadGroup("workers", "worker-1", 0, 0,
		StreamCursor{Key: key, ID: ">"})
	require.NoError(t, err)
	_, err = admin.Do("XDEL", key, id)
	require.NoError(t, err)
	batches, err = stream.ReadGroupWithCtx(ctx, "workers", "worker-1", 0, 0,
		StreamCursor{Key: key, ID: "0"})
	require.NoError(t, err)
	require.Equal(t, []StreamBatch{{Name: key, Messages: []StreamMsg{{ID: id}}}}, batches)
}
