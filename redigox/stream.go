package redigox

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// StreamConn runs stream commands on one connection. Use it from one goroutine
// at a time. A blocking read occupies the connection until it returns.
type StreamConn struct {
	c connWithContext
}

// Close closes or returns the underlying connection.
func (s StreamConn) Close() { closeConn(s.c) }

func (s StreamConn) do(command string, args ...any) (Value, error) {
	if s.c == nil {
		return Value{}, errNoConn
	}
	return s.c.Do(command, args...)
}

// StreamCursor identifies a stream and the starting ID for a read.
type StreamCursor struct {
	Key string
	ID  string
}

// Add appends alternating fields and values and returns the new entry ID.
// Pass "*" to let the server generate the ID.
func (s StreamConn) Add(key, id string, fields ...any) (string, error) {
	reply, err := s.do("XADD", append([]any{key, id}, fields...)...)
	if err != nil {
		return "", err
	}
	return reply.ToString()
}

// Range returns messages in ascending ID order between start and end.
// Use "-" and "+" for the full range and zero count for no limit.
func (s StreamConn) Range(key, start, end string, count int) ([]StreamMsg, error) {
	args := []any{key, start, end}
	if count > 0 {
		args = append(args, "COUNT", count)
	}
	reply, err := s.do("XRANGE", args...)
	if err != nil {
		return nil, err
	}
	items, err := reply.AsArray()
	if err != nil {
		return nil, fmt.Errorf("redigox: stream message list: %w", err)
	}
	return decodeStreamItems(items, "message", decodeStreamMsg)
}

// CreateGroup creates a consumer group starting at id. Set mkStream to create
// an empty stream if the key does not exist.
func (s StreamConn) CreateGroup(key, group, id string, mkStream bool) error {
	args := []any{"CREATE", key, group, id}
	if mkStream {
		args = append(args, "MKSTREAM")
	}
	_, err := s.do("XGROUP", args...)
	return err
}

// Read reads messages after each cursor's ID. A positive count limits the
// number of messages per stream. Zero uses the server default.
// Zero block reads without waiting, a positive block sets the server wait
// time, and a negative block lets the server wait indefinitely.
// A missing reply or server-side block timeout returns nil, nil.
func (s StreamConn) Read(count int, block time.Duration, cursors ...StreamCursor) ([]StreamBatch, error) {
	return s.ReadWithCtx(context.Background(), count, block, cursors...)
}

// ReadWithCtx is like Read with cancellation. Canceling an in-flight read
// closes the underlying socket.
func (s StreamConn) ReadWithCtx(ctx context.Context, count int, block time.Duration, cursors ...StreamCursor) ([]StreamBatch, error) {
	return s.readWithCtx(ctx, "XREAD", nil, count, block, cursors)
}

// ReadGroup reads entries for a consumer. Use ">" as the cursor ID for
// new entries, and Ack after processing them. Count and block follow Read.
func (s StreamConn) ReadGroup(group, consumer string, count int, block time.Duration, cursors ...StreamCursor) ([]StreamBatch, error) {
	return s.ReadGroupWithCtx(context.Background(), group, consumer, count, block, cursors...)
}

// ReadGroupWithCtx is like ReadGroup with the cancellation behavior of
// ReadWithCtx.
func (s StreamConn) ReadGroupWithCtx(ctx context.Context, group, consumer string, count int, block time.Duration, cursors ...StreamCursor) ([]StreamBatch, error) {
	return s.readWithCtx(ctx, "XREADGROUP", []any{"GROUP", group, consumer}, count, block, cursors)
}

// Ack acknowledges entries and returns the number removed from the pending list.
func (s StreamConn) Ack(key, group string, ids ...string) (int64, error) {
	args := make([]any, 2, 2+len(ids))
	args[0], args[1] = key, group
	for _, id := range ids {
		args = append(args, id)
	}
	reply, err := s.do("XACK", args...)
	if err != nil {
		return 0, err
	}
	return reply.ToInt64()
}

// Pending returns the group's pending count, ID range, and per-consumer counts.
func (s StreamConn) Pending(key, group string) (StreamPending, error) {
	reply := receivedResult(s.do("XPENDING", key, group))
	summary, present, err := reply.GetT4[int64, string, string, Value]()
	if err != nil {
		return StreamPending{}, err
	}
	if !present[0] {
		return StreamPending{}, protocolError("missing pending count")
	}
	result := StreamPending{Count: summary.V0, MinId: summary.V1, MaxId: summary.V2}
	if !present[3] {
		return result, nil
	}
	items, err := summary.V3.AsArray()
	if err != nil {
		return StreamPending{}, err
	}
	result.Consumers, err = decodeStreamItems(items, "pending consumer", func(value Value) (T2[string, int64], error) {
		pair, present, err := receivedResult(value, nil).GetT2[string, int64]()
		if err == nil && present != [2]bool{true, true} {
			err = protocolError("missing pending consumer field")
		}
		return pair, err
	})
	if err != nil {
		return StreamPending{}, err
	}
	return result, nil
}

// PendingEntries lists up to count pending entries. Use "-" and "+" for the
// full range. An empty consumer or nonpositive minIdle omits that filter.
func (s StreamConn) PendingEntries(key, group, start, end string, count int, minIdle time.Duration, consumer string) ([]StreamPendingEntry, error) {
	args := []any{key, group}
	if minIdle > 0 {
		args = append(args, "IDLE", streamMillis(minIdle))
	}
	args = append(args, start, end, count)
	if consumer != "" {
		args = append(args, consumer)
	}
	reply, err := s.do("XPENDING", args...)
	if err != nil {
		return nil, err
	}
	items, err := reply.AsArray()
	if err != nil {
		return nil, err
	}
	return decodeStreamItems(items, "pending entry", func(value Value) (StreamPendingEntry, error) {
		entry, present, err := receivedResult(value, nil).GetT4[string, string, int64, int64]()
		if err == nil && present != [4]bool{true, true, true, true} {
			err = protocolError("missing pending entry field")
		}
		return StreamPendingEntry{Id: entry.V0, Consumer: entry.V1, Idle: entry.V2, Deliveries: entry.V3}, err
	})
}

// AutoClaim transfers sufficiently idle messages to consumer. Start at "0-0"
// and pass NextId to continue. A zero count uses the server default.
func (s StreamConn) AutoClaim(key, group, consumer string, minIdle time.Duration, start string, count int) (StreamAutoClaim, error) {
	next, items, deleted, err := s.autoClaim(key, group, consumer, minIdle, start, count, false)
	if err != nil {
		return StreamAutoClaim{}, err
	}
	entries, err := decodeStreamItems(items, "claimed entry", decodeStreamMsg)
	if err != nil {
		return StreamAutoClaim{}, err
	}
	return StreamAutoClaim{NextId: next, Entries: entries, DeletedIds: deleted}, nil
}

// AutoClaimIds is like AutoClaim with JUSTID. It returns IDs and leaves each
// claimed message's delivery count unchanged.
func (s StreamConn) AutoClaimIds(key, group, consumer string, minIdle time.Duration, start string, count int) (StreamAutoClaimIds, error) {
	next, items, deleted, err := s.autoClaim(key, group, consumer, minIdle, start, count, true)
	if err != nil {
		return StreamAutoClaimIds{}, err
	}
	entries, err := decodeStreamItems(items, "claimed ID", Value.ToString)
	if err != nil {
		return StreamAutoClaimIds{}, err
	}
	return StreamAutoClaimIds{NextId: next, Entries: entries, DeletedIds: deleted}, nil
}

func (s StreamConn) autoClaim(key, group, consumer string, minIdle time.Duration, start string, count int, justID bool) (string, ArrayView, []string, error) {
	args := []any{key, group, consumer, streamMillis(minIdle), start}
	if count != 0 {
		args = append(args, "COUNT", count)
	}
	if justID {
		args = append(args, "JUSTID")
	}
	reply, err := s.do("XAUTOCLAIM", args...)
	if err != nil {
		return "", ArrayView{}, nil, err
	}
	fields, err := reply.AsArray()
	if err != nil {
		return "", ArrayView{}, nil, err
	}
	if fields.Len() != 2 && fields.Len() != 3 {
		return "", ArrayView{}, nil, protocolError("invalid XAUTOCLAIM reply length")
	}
	next, err := fields.at(0).ToString()
	if err != nil {
		return "", ArrayView{}, nil, err
	}
	items, err := fields.at(1).AsArray()
	if err != nil || fields.Len() == 2 {
		return next, items, nil, err
	}
	deleted, err := fields.at(2).AsArray()
	if err != nil {
		return "", ArrayView{}, nil, err
	}
	ids, err := decodeStreamItems(deleted, "deleted ID", Value.ToString)
	return next, items, ids, err
}

func streamMillis(duration time.Duration) int64 {
	millis := duration.Milliseconds()
	if duration%time.Millisecond > 0 {
		millis++
	}
	return millis
}

// Info returns the stream's metadata and its first and last entries.
func (s StreamConn) Info(key string) (StreamInfo, error) {
	reply, err := s.do("XINFO", "STREAM", key)
	if err != nil {
		return StreamInfo{}, err
	}
	fields, err := streamInfoFields(reply)
	if err != nil {
		return StreamInfo{}, err
	}
	var info StreamInfo
	err = errors.Join(
		streamInfoField(fields, "length", &info.Length, Value.ToInt64),
		streamInfoField(fields, "radix-tree-keys", &info.RadixTreeKeys, Value.ToInt64),
		streamInfoField(fields, "radix-tree-nodes", &info.RadixTreeNodes, Value.ToInt64),
		streamInfoField(fields, "last-generated-id", &info.LastGeneratedId, Value.ToString),
		streamInfoField(fields, "max-deleted-entry-id", &info.MaxDeletedId, Value.ToString),
		streamInfoField(fields, "entries-added", &info.EntriesAdded, Value.ToInt64),
		streamInfoField(fields, "recorded-first-entry-id", &info.RecordedFirstId, Value.ToString),
		streamInfoField(fields, "groups", &info.Groups, Value.ToInt64),
		streamInfoField(fields, "first-entry", &info.FirstEntry, optionalStreamMsg),
		streamInfoField(fields, "last-entry", &info.LastEntry, optionalStreamMsg),
	)
	if err != nil {
		return StreamInfo{}, err
	}
	return info, nil
}

// Groups returns metadata for the stream's consumer groups.
func (s StreamConn) Groups(key string) ([]StreamGroupInfo, error) {
	reply, err := s.do("XINFO", "GROUPS", key)
	if err != nil {
		return nil, err
	}
	items, err := reply.AsArray()
	if err != nil {
		return nil, err
	}
	return decodeStreamItems(items, "group info", func(value Value) (StreamGroupInfo, error) {
		fields, err := streamInfoFields(value)
		if err != nil {
			return StreamGroupInfo{}, err
		}
		var info StreamGroupInfo
		err = errors.Join(
			streamInfoField(fields, "name", &info.Name, Value.ToString),
			streamInfoField(fields, "consumers", &info.Consumers, Value.ToInt64),
			streamInfoField(fields, "pending", &info.Pending, Value.ToInt64),
			streamInfoField(fields, "last-delivered-id", &info.LastDeliveredId, Value.ToString),
			streamInfoField(fields, "entries-read", &info.EntriesRead, optionalStreamInt),
			streamInfoField(fields, "lag", &info.Lag, optionalStreamInt),
		)
		return info, err
	})
}

// Consumers returns metadata for the consumers in a group.
func (s StreamConn) Consumers(key, group string) ([]StreamConsumerInfo, error) {
	reply, err := s.do("XINFO", "CONSUMERS", key, group)
	if err != nil {
		return nil, err
	}
	items, err := reply.AsArray()
	if err != nil {
		return nil, err
	}
	return decodeStreamItems(items, "consumer info", func(value Value) (StreamConsumerInfo, error) {
		fields, err := streamInfoFields(value)
		if err != nil {
			return StreamConsumerInfo{}, err
		}
		var info StreamConsumerInfo
		err = errors.Join(
			streamInfoField(fields, "name", &info.Name, Value.ToString),
			streamInfoField(fields, "pending", &info.Pending, Value.ToInt64),
			streamInfoField(fields, "idle", &info.Idle, Value.ToInt64),
			streamInfoField(fields, "inactive", &info.Inactive, optionalStreamInt),
		)
		return info, err
	})
}

func streamInfoFields(reply Value) (map[string]Value, error) {
	if reply.Kind() == KindMap {
		return receivedResult(reply, nil).GetMap[string, Value]()
	}
	return receivedResult(reply, nil).GetMapFlat[string, Value]()
}

func streamInfoField[T any](fields map[string]Value, name string, dst *T, decode func(Value) (T, error)) error {
	value, exists := fields[name]
	if !exists || value.Kind() == KindInvalid {
		return nil // Optional fields can be absent or null.
	}
	decoded, err := decode(value)
	if err != nil {
		return fmt.Errorf("redigox: stream info field %q: %w", name, err)
	}
	*dst = decoded
	return nil
}

func optionalStreamInt(value Value) (*int64, error) {
	number, err := value.ToInt64()
	if err != nil {
		return nil, err
	}
	return &number, nil
}

func optionalStreamMsg(value Value) (*StreamMsg, error) {
	msg, err := decodeStreamMsg(value)
	if err != nil {
		return nil, err
	}
	return &msg, nil
}

func (s StreamConn) readWithCtx(ctx context.Context, command string, args []any, count int, block time.Duration, cursors []StreamCursor) ([]StreamBatch, error) {
	if len(cursors) == 0 {
		return nil, errors.New("redigox: stream read requires at least one cursor")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if s.c == nil {
		return nil, errNoConn
	}
	if count > 0 {
		args = append(args, "COUNT", count)
	}
	if block != 0 {
		args = append(args, "BLOCK", streamMillis(max(block, 0)))
	}
	args = append(args, "STREAMS")
	for _, cursor := range cursors {
		args = append(args, cursor.Key)
	}
	for _, cursor := range cursors {
		args = append(args, cursor.ID)
	}

	var reply Value
	var err error
	if cluster, ok := s.c.(*clusterConn); ok {
		slot := Slot(cursors[0].Key)
		for _, cursor := range cursors[1:] {
			if Slot(cursor.Key) != slot {
				return nil, Error("CROSSSLOT Keys in request don't hash to the same slot")
			}
		}
		reply, err = cluster.doContext(ctx, slot, command, args...)
	} else {
		reply, err = s.c.DoContext(ctx, command, args...)
	}
	if err != nil {
		return nil, err
	}
	items, err := reply.AsArray()
	if err == ErrNil {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("redigox: stream reply list: %w", err)
	}
	return decodeStreamItems(items, "reply", streamReply)
}

// StreamBatch contains the name and messages of one stream.
type StreamBatch struct {
	Name     string
	Messages []StreamMsg
}

// StreamMsg contains an entry ID and ordered field-value pairs.
// Each pair holds the field name in V0 and its raw value in V1.
// Fields is nil if a pending entry was deleted from the stream.
type StreamMsg struct {
	ID     string
	Fields []T2[string, []byte]
}

// GetField converts the first field with the given name. A missing field or
// null value returns the zero value, false, and a nil error.
func (m StreamMsg) GetField[T RedisType](name string) (T, bool, error) {
	var zero T
	for _, field := range m.Fields {
		if field.V0 != name {
			continue
		}
		if field.V1 == nil {
			break
		}
		value, err := convFunc[T]()(bulkData(field.V1))
		if err != nil {
			return zero, false, fmt.Errorf("redigox: stream field %q: %w", name, err)
		}
		return value, true, nil
	}
	return zero, false, nil
}

// StreamPending summarizes a consumer group's pending entries.
type StreamPending struct {
	Count     int64
	MinId     string
	MaxId     string
	Consumers []T2[string, int64]
}

// StreamPendingEntry describes an entry awaiting acknowledgment.
type StreamPendingEntry struct {
	Id         string
	Consumer   string
	Idle       int64
	Deliveries int64
}

// StreamAutoClaim contains claimed messages and the cursor for the next call.
type StreamAutoClaim struct {
	NextId     string
	Entries    []StreamMsg
	DeletedIds []string
}

// StreamAutoClaimIds contains claimed message IDs when JUSTID is used.
type StreamAutoClaimIds struct {
	NextId     string
	Entries    []string
	DeletedIds []string
}

// StreamInfo describes a stream and its first and last entries.
type StreamInfo struct {
	Length          int64      `json:"length"`
	RadixTreeKeys   int64      `json:"radix-tree-keys"`
	RadixTreeNodes  int64      `json:"radix-tree-nodes"`
	LastGeneratedId string     `json:"last-generated-id"`
	MaxDeletedId    string     `json:"max-deleted-entry-id"`
	EntriesAdded    int64      `json:"entries-added"`
	RecordedFirstId string     `json:"recorded-first-entry-id"`
	Groups          int64      `json:"groups"`
	FirstEntry      *StreamMsg `json:"first-entry"`
	LastEntry       *StreamMsg `json:"last-entry"`
}

// StreamGroupInfo describes a stream's consumer group.
type StreamGroupInfo struct {
	Name            string `json:"name"`
	Consumers       int64  `json:"consumers"`
	Pending         int64  `json:"pending"`
	LastDeliveredId string `json:"last-delivered-id"`
	EntriesRead     *int64 `json:"entries-read"`
	Lag             *int64 `json:"lag"`
}

// StreamConsumerInfo describes a consumer within a stream group.
type StreamConsumerInfo struct {
	Name     string `json:"name"`
	Pending  int64  `json:"pending"`
	Idle     int64  `json:"idle"`
	Inactive *int64 `json:"inactive"`
}

// streamReply decodes one [stream name, messages] entry from an XREAD reply.
func streamReply(reply Value) (StreamBatch, error) {
	values, err := reply.AsArray()
	if err != nil {
		return StreamBatch{}, err
	}
	if values.Len() != 2 {
		return StreamBatch{}, fmt.Errorf("redigox: expected 2 stream fields, got %d", values.Len())
	}
	name, err := values.at(0).ToString()
	if err != nil {
		return StreamBatch{}, fmt.Errorf("redigox: stream name: %w", err)
	}
	items, err := values.at(1).AsArray()
	if err != nil {
		return StreamBatch{}, fmt.Errorf("redigox: stream message list: %w", err)
	}
	messages, err := decodeStreamItems(items, "message", decodeStreamMsg)
	if err != nil {
		return StreamBatch{}, err
	}
	return StreamBatch{Name: name, Messages: messages}, nil
}

func decodeStreamItems[T any](values ArrayView, item string, decode func(Value) (T, error)) ([]T, error) {
	result := make([]T, values.Len())
	for i := range result {
		value, err := decode(values.at(i))
		if err != nil {
			return nil, fmt.Errorf("redigox: stream %s %d: %w", item, i, err)
		}
		result[i] = value
	}
	return result, nil
}

func decodeStreamMsg(reply Value) (StreamMsg, error) {
	values, err := reply.AsArray()
	if err != nil {
		return StreamMsg{}, err
	}
	if values.Len() != 2 {
		return StreamMsg{}, fmt.Errorf("redigox: expected 2 message fields, got %d", values.Len())
	}
	id, err := values.at(0).ToString()
	if err != nil {
		return StreamMsg{}, fmt.Errorf("redigox: stream message ID: %w", err)
	}
	fields, err := values.at(1).AsArray()
	switch err {
	case nil:
	case ErrNil:
		return StreamMsg{ID: id}, nil
	default:
		return StreamMsg{}, fmt.Errorf("redigox: stream message data: %w", err)
	}
	if fields.Len()%2 != 0 {
		return StreamMsg{}, fmt.Errorf("redigox: expected an even number of message data fields, got %d", fields.Len())
	}
	type Field = T2[string, []byte]
	pairs := make([]Field, fields.Len()/2)
	for i := range pairs {
		name, err := fields.at(2 * i).ToString()
		if err != nil {
			return StreamMsg{}, fmt.Errorf("redigox: stream message field %d name: %w", i, err)
		}
		value, err := fields.at(2*i + 1).ToBytes()
		if err != nil && err != ErrNil {
			return StreamMsg{}, fmt.Errorf("redigox: stream message field %d value: %w", i, err)
		}
		pairs[i] = Field{V0: name, V1: value}
	}
	return StreamMsg{ID: id, Fields: pairs}, nil
}
