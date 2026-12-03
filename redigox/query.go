package redigox

import (
	"errors"
	"fmt"
	"slices"
)

// QueryConn adds typed commands to a Redigo connection.
type QueryConn struct {
	Conn
}

// DialQuery connects to a Redis server and returns a QueryConn.
func DialQuery(network, address string, options ...DialOption) (QueryConn, error) {
	conn, err := Dial(network, address, options...)
	if err != nil {
		return QueryConn{}, err
	}
	return WrapConn(conn), nil
}

// WrapConn returns a QueryConn backed by conn. Closing it closes conn.
func WrapConn(conn Conn) QueryConn {
	return QueryConn{Conn: conn}
}

// Command is a Redis command bound to a connection.
type Command struct {
	conn commandExecutor
	name string
	args []any
}

type commandExecutor interface {
	Do(string, ...any) (any, error)
}

// Cmd prepares a command. Each query on the command executes it once.
func (c QueryConn) Cmd(command string, args ...any) Command {
	return newCommand(c.Conn, command, args)
}

func newCommand(conn commandExecutor, command string, args []any) Command {
	return Command{conn: conn, name: command, args: slices.Clone(args)}
}

func (c Command) do() (any, error) {
	if c.conn == nil {
		return nil, errors.New("redigox: command has no connection")
	}
	return c.conn.Do(c.name, c.args...)
}

// arrayReply distinguishes a null reply from an empty array.
func (c Command) arrayReply() ([]any, bool, error) {
	reply, err := c.do()
	var values []any
	if err == nil {
		values, err = Values(reply)
	}
	if errors.Is(err, ErrNil) {
		return nil, false, nil
	}
	return values, err == nil, err
}

// RedisType is a target for converting one Redis reply or one element of a
// collection. GeoPos and StreamRes decode explicitly defined reply shapes.
type RedisType interface {
	int32 | int64 | float64 | bool | string | []byte | GeoPos | StreamRes
}

func convFunc[T RedisType]() func(any) (T, error) {
	var converter any
	switch any(*new(T)).(type) {
	case int32:
		converter = Int32
	case int64:
		converter = Int64
	case float64:
		converter = Float64
	case bool:
		converter = Bool
	case string:
		converter = String
	case []byte:
		converter = Bytes
	case GeoPos:
		converter = Position
	case StreamRes:
		converter = Stream
	default:
		panic("redigox: missing RedisType converter")
	}
	return converter.(func(any) (T, error))
}

// Query executes the command and converts its reply to one value of type T.
// A null reply or ErrNil returns the zero value, false, and a nil error.
func (c Command) Query[T RedisType]() (T, bool, error) {
	reply, err := c.do()
	var zero T
	if errors.Is(err, ErrNil) {
		return zero, false, nil
	}
	if err != nil {
		return zero, false, err
	}

	value, err := convFunc[T]()(reply)
	// An ErrNil wrapped by a converter describes a missing field.
	if err == ErrNil {
		return zero, false, nil
	}
	if err != nil {
		return zero, false, err
	}
	return value, true, nil
}

// QuerySlice decodes an array and returns a presence flag for each item.
// A null item leaves the corresponding value at its zero value.
func (c Command) QuerySlice[T RedisType]() ([]T, []bool, error) {
	values, ok, err := c.arrayReply()
	if !ok {
		return nil, nil, err
	}
	convert := convFunc[T]()
	result := make([]T, len(values))
	present := make([]bool, len(values))
	for i, value := range values {
		result[i], err = convert(value)
		if err != nil && err != ErrNil {
			return nil, nil, fmt.Errorf("redigox: array element %d: %w", i, err)
		}
		present[i] = err == nil
	}
	return result, present, nil
}

// QueryMap decodes an array of alternating keys and values. Null keys are
// rejected, and null values are stored as the zero value of V.
// A null reply returns an empty map.
func (c Command) QueryMap[K interface {
	comparable
	RedisType
}, V RedisType]() (map[K]V, error) {
	values, _, err := c.arrayReply()
	if err != nil {
		return nil, err
	}
	if len(values)%2 != 0 {
		return nil, fmt.Errorf("redigox: expected an even number of map elements, got %d", len(values))
	}

	convertKey := convFunc[K]()
	convertValue := convFunc[V]()
	result := make(map[K]V, len(values)/2)
	for i := 0; i < len(values); i += 2 {
		key, err := convertKey(values[i])
		if err == ErrNil {
			return nil, fmt.Errorf("redigox: map key %d is null", i/2)
		}
		if err != nil {
			return nil, fmt.Errorf("redigox: map key %d: %w", i/2, err)
		}
		value, err := convertValue(values[i+1])
		if err != nil && err != ErrNil {
			return nil, fmt.Errorf("redigox: map value %d: %w", i/2, err)
		}
		result[key] = value
	}
	return result, nil
}

// QueryT2 decodes two positional values and their presence flags.
func (c Command) QueryT2[A, B RedisType]() (T2[A, B], [2]bool, error) {
	type R = T2[A, B]
	var result R
	var present [2]bool
	values, ok, err := c.arrayReply()
	if !ok {
		return result, present, err
	}
	if len(values) != len(present) {
		return result, present, fmt.Errorf("redigox: expected %d tuple fields, got %d", len(present), len(values))
	}

	var fieldErrors [len(present)]error
	result.V0, fieldErrors[0] = convFunc[A]()(values[0])
	result.V1, fieldErrors[1] = convFunc[B]()(values[1])

	var errs []error
	for i, fieldErr := range fieldErrors {
		present[i] = fieldErr == nil
		if fieldErr != nil && fieldErr != ErrNil {
			errs = append(errs, fmt.Errorf("redigox: tuple field %d: %w", i, fieldErr))
		}
	}
	if len(errs) > 0 {
		return R{}, [2]bool{}, errors.Join(errs...)
	}
	return result, present, nil
}

// QueryT3 decodes three positional values and their presence flags.
func (c Command) QueryT3[A, B, C RedisType]() (T3[A, B, C], [3]bool, error) {
	type R = T3[A, B, C]
	var result R
	var present [3]bool
	values, ok, err := c.arrayReply()
	if !ok {
		return result, present, err
	}
	if len(values) != len(present) {
		return result, present, fmt.Errorf("redigox: expected %d tuple fields, got %d", len(present), len(values))
	}

	var fieldErrors [len(present)]error
	result.V0, fieldErrors[0] = convFunc[A]()(values[0])
	result.V1, fieldErrors[1] = convFunc[B]()(values[1])
	result.V2, fieldErrors[2] = convFunc[C]()(values[2])

	var errs []error
	for i, fieldErr := range fieldErrors {
		present[i] = fieldErr == nil
		if fieldErr != nil && fieldErr != ErrNil {
			errs = append(errs, fmt.Errorf("redigox: tuple field %d: %w", i, fieldErr))
		}
	}
	if len(errs) > 0 {
		return R{}, [3]bool{}, errors.Join(errs...)
	}
	return result, present, nil
}

// QueryT4 decodes four positional values and their presence flags.
func (c Command) QueryT4[A, B, C, D RedisType]() (T4[A, B, C, D], [4]bool, error) {
	type R = T4[A, B, C, D]
	var result R
	var present [4]bool
	values, ok, err := c.arrayReply()
	if !ok {
		return result, present, err
	}
	if len(values) != len(present) {
		return result, present, fmt.Errorf("redigox: expected %d tuple fields, got %d", len(present), len(values))
	}

	var fieldErrors [len(present)]error
	result.V0, fieldErrors[0] = convFunc[A]()(values[0])
	result.V1, fieldErrors[1] = convFunc[B]()(values[1])
	result.V2, fieldErrors[2] = convFunc[C]()(values[2])
	result.V3, fieldErrors[3] = convFunc[D]()(values[3])

	var errs []error
	for i, fieldErr := range fieldErrors {
		present[i] = fieldErr == nil
		if fieldErr != nil && fieldErr != ErrNil {
			errs = append(errs, fmt.Errorf("redigox: tuple field %d: %w", i, fieldErr))
		}
	}
	if len(errs) > 0 {
		return R{}, [4]bool{}, errors.Join(errs...)
	}
	return result, present, nil
}

// QueryT5 decodes five positional values and their presence flags.
func (c Command) QueryT5[A, B, C, D, E RedisType]() (T5[A, B, C, D, E], [5]bool, error) {
	type R = T5[A, B, C, D, E]
	var result R
	var present [5]bool
	values, ok, err := c.arrayReply()
	if !ok {
		return result, present, err
	}
	if len(values) != len(present) {
		return result, present, fmt.Errorf("redigox: expected %d tuple fields, got %d", len(present), len(values))
	}

	var fieldErrors [len(present)]error
	result.V0, fieldErrors[0] = convFunc[A]()(values[0])
	result.V1, fieldErrors[1] = convFunc[B]()(values[1])
	result.V2, fieldErrors[2] = convFunc[C]()(values[2])
	result.V3, fieldErrors[3] = convFunc[D]()(values[3])
	result.V4, fieldErrors[4] = convFunc[E]()(values[4])

	var errs []error
	for i, fieldErr := range fieldErrors {
		present[i] = fieldErr == nil
		if fieldErr != nil && fieldErr != ErrNil {
			errs = append(errs, fmt.Errorf("redigox: tuple field %d: %w", i, fieldErr))
		}
	}
	if len(errs) > 0 {
		return R{}, [5]bool{}, errors.Join(errs...)
	}
	return result, present, nil
}

// QueryT6 decodes six positional values and their presence flags.
func (c Command) QueryT6[A, B, C, D, E, F RedisType]() (T6[A, B, C, D, E, F], [6]bool, error) {
	type R = T6[A, B, C, D, E, F]
	var result R
	var present [6]bool
	values, ok, err := c.arrayReply()
	if !ok {
		return result, present, err
	}
	if len(values) != len(present) {
		return result, present, fmt.Errorf("redigox: expected %d tuple fields, got %d", len(present), len(values))
	}

	var fieldErrors [len(present)]error
	result.V0, fieldErrors[0] = convFunc[A]()(values[0])
	result.V1, fieldErrors[1] = convFunc[B]()(values[1])
	result.V2, fieldErrors[2] = convFunc[C]()(values[2])
	result.V3, fieldErrors[3] = convFunc[D]()(values[3])
	result.V4, fieldErrors[4] = convFunc[E]()(values[4])
	result.V5, fieldErrors[5] = convFunc[F]()(values[5])

	var errs []error
	for i, fieldErr := range fieldErrors {
		present[i] = fieldErr == nil
		if fieldErr != nil && fieldErr != ErrNil {
			errs = append(errs, fmt.Errorf("redigox: tuple field %d: %w", i, fieldErr))
		}
	}
	if len(errs) > 0 {
		return R{}, [6]bool{}, errors.Join(errs...)
	}
	return result, present, nil
}

// QueryT7 decodes seven positional values and their presence flags.
func (c Command) QueryT7[A, B, C, D, E, F, G RedisType]() (T7[A, B, C, D, E, F, G], [7]bool, error) {
	type R = T7[A, B, C, D, E, F, G]
	var result R
	var present [7]bool
	values, ok, err := c.arrayReply()
	if !ok {
		return result, present, err
	}
	if len(values) != len(present) {
		return result, present, fmt.Errorf("redigox: expected %d tuple fields, got %d", len(present), len(values))
	}

	var fieldErrors [len(present)]error
	result.V0, fieldErrors[0] = convFunc[A]()(values[0])
	result.V1, fieldErrors[1] = convFunc[B]()(values[1])
	result.V2, fieldErrors[2] = convFunc[C]()(values[2])
	result.V3, fieldErrors[3] = convFunc[D]()(values[3])
	result.V4, fieldErrors[4] = convFunc[E]()(values[4])
	result.V5, fieldErrors[5] = convFunc[F]()(values[5])
	result.V6, fieldErrors[6] = convFunc[G]()(values[6])

	var errs []error
	for i, fieldErr := range fieldErrors {
		present[i] = fieldErr == nil
		if fieldErr != nil && fieldErr != ErrNil {
			errs = append(errs, fmt.Errorf("redigox: tuple field %d: %w", i, fieldErr))
		}
	}
	if len(errs) > 0 {
		return R{}, [7]bool{}, errors.Join(errs...)
	}
	return result, present, nil
}

// QueryT8 decodes eight positional values and their presence flags.
func (c Command) QueryT8[A, B, C, D, E, F, G, H RedisType]() (T8[A, B, C, D, E, F, G, H], [8]bool, error) {
	type R = T8[A, B, C, D, E, F, G, H]
	var result R
	var present [8]bool
	values, ok, err := c.arrayReply()
	if !ok {
		return result, present, err
	}
	if len(values) != len(present) {
		return result, present, fmt.Errorf("redigox: expected %d tuple fields, got %d", len(present), len(values))
	}

	var fieldErrors [len(present)]error
	result.V0, fieldErrors[0] = convFunc[A]()(values[0])
	result.V1, fieldErrors[1] = convFunc[B]()(values[1])
	result.V2, fieldErrors[2] = convFunc[C]()(values[2])
	result.V3, fieldErrors[3] = convFunc[D]()(values[3])
	result.V4, fieldErrors[4] = convFunc[E]()(values[4])
	result.V5, fieldErrors[5] = convFunc[F]()(values[5])
	result.V6, fieldErrors[6] = convFunc[G]()(values[6])
	result.V7, fieldErrors[7] = convFunc[H]()(values[7])

	var errs []error
	for i, fieldErr := range fieldErrors {
		present[i] = fieldErr == nil
		if fieldErr != nil && fieldErr != ErrNil {
			errs = append(errs, fmt.Errorf("redigox: tuple field %d: %w", i, fieldErr))
		}
	}
	if len(errs) > 0 {
		return R{}, [8]bool{}, errors.Join(errs...)
	}
	return result, present, nil
}

// QueryT2Slice decodes each sub-array as a two-field tuple and pairs it with
// its presence flags.
func (c Command) QueryT2Slice[A, B RedisType]() ([]T2[T2[A, B], [2]bool], error) {
	type R = T2[T2[A, B], [2]bool]
	values, ok, err := c.arrayReply()
	if !ok {
		return nil, err
	}

	convertA := convFunc[A]()
	convertB := convFunc[B]()
	result := make([]R, len(values))
	var errs []error
	for i, value := range values {
		items, err := Values(value)
		if err != nil {
			errs = append(errs, fmt.Errorf("redigox: tuple row %d: %w", i, err))
			continue
		}
		var row R
		if len(items) != len(row.V1) {
			errs = append(errs, fmt.Errorf("redigox: tuple row %d: expected %d tuple fields, got %d", i, len(row.V1), len(items)))
			continue
		}

		var fieldErrors [len(row.V1)]error
		row.V0.V0, fieldErrors[0] = convertA(items[0])
		row.V0.V1, fieldErrors[1] = convertB(items[1])

		for j, fieldErr := range fieldErrors {
			row.V1[j] = fieldErr == nil
			if fieldErr != nil && fieldErr != ErrNil {
				errs = append(errs, fmt.Errorf("redigox: tuple row %d, field %d: %w", i, j, fieldErr))
			}
		}
		result[i] = row
	}
	if len(errs) > 0 {
		return nil, errors.Join(errs...)
	}
	return result, nil
}

// QueryT3Slice decodes each sub-array as a three-field tuple and pairs it with
// its presence flags.
func (c Command) QueryT3Slice[A, B, C RedisType]() ([]T2[T3[A, B, C], [3]bool], error) {
	type R = T2[T3[A, B, C], [3]bool]
	values, ok, err := c.arrayReply()
	if !ok {
		return nil, err
	}

	convertA := convFunc[A]()
	convertB := convFunc[B]()
	convertC := convFunc[C]()
	result := make([]R, len(values))
	var errs []error
	for i, value := range values {
		items, err := Values(value)
		if err != nil {
			errs = append(errs, fmt.Errorf("redigox: tuple row %d: %w", i, err))
			continue
		}
		var row R
		if len(items) != len(row.V1) {
			errs = append(errs, fmt.Errorf("redigox: tuple row %d: expected %d tuple fields, got %d", i, len(row.V1), len(items)))
			continue
		}

		var fieldErrors [len(row.V1)]error
		row.V0.V0, fieldErrors[0] = convertA(items[0])
		row.V0.V1, fieldErrors[1] = convertB(items[1])
		row.V0.V2, fieldErrors[2] = convertC(items[2])

		for j, fieldErr := range fieldErrors {
			row.V1[j] = fieldErr == nil
			if fieldErr != nil && fieldErr != ErrNil {
				errs = append(errs, fmt.Errorf("redigox: tuple row %d, field %d: %w", i, j, fieldErr))
			}
		}
		result[i] = row
	}
	if len(errs) > 0 {
		return nil, errors.Join(errs...)
	}
	return result, nil
}

// QueryT4Slice decodes each sub-array as a four-field tuple and pairs it with
// its presence flags.
func (c Command) QueryT4Slice[A, B, C, D RedisType]() ([]T2[T4[A, B, C, D], [4]bool], error) {
	type R = T2[T4[A, B, C, D], [4]bool]
	values, ok, err := c.arrayReply()
	if !ok {
		return nil, err
	}

	convertA := convFunc[A]()
	convertB := convFunc[B]()
	convertC := convFunc[C]()
	convertD := convFunc[D]()
	result := make([]R, len(values))
	var errs []error
	for i, value := range values {
		items, err := Values(value)
		if err != nil {
			errs = append(errs, fmt.Errorf("redigox: tuple row %d: %w", i, err))
			continue
		}
		var row R
		if len(items) != len(row.V1) {
			errs = append(errs, fmt.Errorf("redigox: tuple row %d: expected %d tuple fields, got %d", i, len(row.V1), len(items)))
			continue
		}

		var fieldErrors [len(row.V1)]error
		row.V0.V0, fieldErrors[0] = convertA(items[0])
		row.V0.V1, fieldErrors[1] = convertB(items[1])
		row.V0.V2, fieldErrors[2] = convertC(items[2])
		row.V0.V3, fieldErrors[3] = convertD(items[3])

		for j, fieldErr := range fieldErrors {
			row.V1[j] = fieldErr == nil
			if fieldErr != nil && fieldErr != ErrNil {
				errs = append(errs, fmt.Errorf("redigox: tuple row %d, field %d: %w", i, j, fieldErr))
			}
		}
		result[i] = row
	}
	if len(errs) > 0 {
		return nil, errors.Join(errs...)
	}
	return result, nil
}

// GeoPos is the longitude and latitude of one geospatial member.
type GeoPos struct {
	Lng float64
	Lat float64
}

// Position decodes one [longitude, latitude] entry from a GEOPOS reply.
func Position(reply any) (GeoPos, error) {
	values, err := Values(reply)
	if err != nil {
		return GeoPos{}, err
	}
	if len(values) != 2 {
		return GeoPos{}, fmt.Errorf("redigox: expected 2 position fields, got %d", len(values))
	}
	lng, err := Float64(values[0])
	if err != nil {
		return GeoPos{}, fmt.Errorf("redigox: longitude: %w", err)
	}
	lat, err := Float64(values[1])
	if err != nil {
		return GeoPos{}, fmt.Errorf("redigox: latitude: %w", err)
	}
	return GeoPos{Lng: lng, Lat: lat}, nil
}

// StreamRes contains the name and messages of one stream group.
type StreamRes struct {
	Name     string
	Messages []StreamMsg
}

// StreamMsg contains an entry ID and alternating binary fields and values.
type StreamMsg struct {
	ID   string
	Data [][]byte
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
	entries, err := Values(values[1])
	if err != nil {
		return StreamRes{}, fmt.Errorf("redigox: stream messages: %w", err)
	}

	messages := make([]StreamMsg, len(entries))
	for i, entry := range entries {
		messages[i], err = decodeStreamMsg(entry)
		if err != nil {
			return StreamRes{}, fmt.Errorf("redigox: stream message %d: %w", i, err)
		}
	}
	return StreamRes{Name: name, Messages: messages}, nil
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
	if err != nil {
		return StreamMsg{}, fmt.Errorf("redigox: stream message data: %w", err)
	}
	data := make([][]byte, len(fields))
	for i, field := range fields {
		data[i], err = Bytes(field)
		if err != nil && err != ErrNil {
			return StreamMsg{}, fmt.Errorf("redigox: stream message data field %d: %w", i, err)
		}
	}
	if len(fields)%2 != 0 {
		return StreamMsg{}, fmt.Errorf("redigox: expected an even number of message data fields, got %d", len(fields))
	}
	return StreamMsg{ID: id, Data: data}, nil
}
