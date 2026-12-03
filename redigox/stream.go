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
	c Conn
}

// WrapStreamConn uses conn as a dedicated stream connection.
// Closing the StreamConn closes conn.
func WrapStreamConn(conn Conn) StreamConn {
	return StreamConn{c: conn}
}

// Close closes or returns the underlying connection.
func (s StreamConn) Close() { closeConn(s.c) }

func (s StreamConn) do(command string, args ...any) (any, error) {
	if s.c == nil {
		return nil, errNoConn
	}
	return s.c.Do(command, args...)
}

// StreamCursor identifies a stream and the starting ID for a read.
type StreamCursor struct {
	Key string
	ID  string
}

// StreamReadOptions controls the count per stream and server-side blocking.
// Zero Count uses the server default. Zero Block reads without blocking,
// a positive Block waits up to that duration, and a negative Block waits
// indefinitely. The context and connection read timeout also apply.
type StreamReadOptions struct {
	Count int
	Block time.Duration
}

// Add appends alternating fields and values and returns the new entry ID.
// Pass "*" to let the server generate the ID.
func (s StreamConn) Add(key, id string, fields ...any) (string, error) {
	reply, err := s.do("XADD", append([]any{key, id}, fields...)...)
	if err != nil {
		return "", err
	}
	return String(reply)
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
	return decodeStreamItems(reply, "message", decodeStreamMsg)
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

// Read reads messages after each cursor's ID. An empty or timed-out read
// returns nil, nil.
func (s StreamConn) Read(options StreamReadOptions, cursors ...StreamCursor) ([]StreamRes, error) {
	return s.ReadWithContext(context.Background(), options, cursors...)
}

// ReadWithContext is like Read with cancellation. Canceling an in-flight read
// closes the underlying socket.
func (s StreamConn) ReadWithContext(ctx context.Context, options StreamReadOptions, cursors ...StreamCursor) ([]StreamRes, error) {
	return s.readWithContext(ctx, "XREAD", nil, options, cursors)
}

// ReadGroup reads entries for a consumer. Use ">" as the cursor ID for
// new entries, and Ack after processing them.
func (s StreamConn) ReadGroup(group, consumer string, options StreamReadOptions, cursors ...StreamCursor) ([]StreamRes, error) {
	return s.ReadGroupWithContext(context.Background(), group, consumer, options, cursors...)
}

// ReadGroupWithContext is like ReadGroup with the cancellation behavior of
// ReadWithContext.
func (s StreamConn) ReadGroupWithContext(ctx context.Context, group, consumer string, options StreamReadOptions, cursors ...StreamCursor) ([]StreamRes, error) {
	return s.readWithContext(ctx, "XREADGROUP", []any{"GROUP", group, consumer}, options, cursors)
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
	return Int64(reply)
}

func (s StreamConn) readWithContext(ctx context.Context, command string, args []any, options StreamReadOptions, cursors []StreamCursor) ([]StreamRes, error) {
	if len(cursors) == 0 {
		return nil, errors.New("redigox: stream read requires at least one cursor")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if s.c == nil {
		return nil, errNoConn
	}
	if options.Count > 0 {
		args = append(args, "COUNT", options.Count)
	}
	if options.Block != 0 {
		block := max(options.Block, 0)
		millis := block.Milliseconds()
		if block%time.Millisecond != 0 {
			millis++
		}
		args = append(args, "BLOCK", millis)
	}
	args = append(args, "STREAMS")
	for _, cursor := range cursors {
		args = append(args, cursor.Key)
	}
	for _, cursor := range cursors {
		args = append(args, cursor.ID)
	}

	var reply any
	var err error
	if cluster, ok := s.c.(*ClusterConn); ok {
		slot := Slot(cursors[0].Key)
		for _, cursor := range cursors[1:] {
			if Slot(cursor.Key) != slot {
				return nil, Error("CROSSSLOT Keys in request don't hash to the same slot")
			}
		}
		reply, err = cluster.doContext(ctx, slot, command, args...)
	} else {
		reply, err = DoContext(s.c, ctx, command, args...)
	}
	if err != nil || reply == nil {
		return nil, err
	}
	return decodeStreamItems(reply, "reply", Stream)
}

// StreamRes contains the name and messages of one stream.
type StreamRes struct {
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
		value, err := convFunc[T]()(field.V1)
		if err != nil {
			return zero, false, fmt.Errorf("redigox: stream field %q: %w", name, err)
		}
		return value, true, nil
	}
	return zero, false, nil
}

// Stream decodes one [stream name, messages] entry from an XREAD reply.
func Stream(reply any) (StreamRes, error) {
	values, err := Values(reply)
	if err != nil {
		return StreamRes{}, err
	}
	if len(values) != 2 {
		return StreamRes{}, fmt.Errorf("redigox: expected 2 stream fields, got %d", len(values))
	}
	name, err := String(values[0])
	if err != nil {
		return StreamRes{}, fmt.Errorf("redigox: stream name: %w", err)
	}
	messages, err := decodeStreamItems(values[1], "message", decodeStreamMsg)
	if err != nil {
		return StreamRes{}, err
	}
	return StreamRes{Name: name, Messages: messages}, nil
}

func decodeStreamItems[T any](reply any, item string, decode func(any) (T, error)) ([]T, error) {
	values, err := Values(reply)
	if err != nil {
		return nil, fmt.Errorf("redigox: stream %s list: %w", item, err)
	}
	result := make([]T, len(values))
	for i, value := range values {
		result[i], err = decode(value)
		if err != nil {
			return nil, fmt.Errorf("redigox: stream %s %d: %w", item, i, err)
		}
	}
	return result, nil
}

func decodeStreamMsg(reply any) (StreamMsg, error) {
	values, err := Values(reply)
	if err != nil {
		return StreamMsg{}, err
	}
	if len(values) != 2 {
		return StreamMsg{}, fmt.Errorf("redigox: expected 2 message fields, got %d", len(values))
	}
	id, err := String(values[0])
	if err != nil {
		return StreamMsg{}, fmt.Errorf("redigox: stream message ID: %w", err)
	}
	fields, err := Values(values[1])
	switch err {
	case nil:
	case ErrNil:
		return StreamMsg{ID: id}, nil
	default:
		return StreamMsg{}, fmt.Errorf("redigox: stream message data: %w", err)
	}
	if len(fields)%2 != 0 {
		return StreamMsg{}, fmt.Errorf("redigox: expected an even number of message data fields, got %d", len(fields))
	}
	type Field = T2[string, []byte]
	pairs := make([]Field, len(fields)/2)
	for i := range pairs {
		name, err := String(fields[2*i])
		if err != nil {
			return StreamMsg{}, fmt.Errorf("redigox: stream message field %d name: %w", i, err)
		}
		value, err := Bytes(fields[2*i+1])
		if err != nil && err != ErrNil {
			return StreamMsg{}, fmt.Errorf("redigox: stream message field %d value: %w", i, err)
		}
		pairs[i] = Field{V0: name, V1: value}
	}
	return StreamMsg{ID: id, Fields: pairs}, nil
}
