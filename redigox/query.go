package redigox

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// QueryConn adds typed queries and pipelines to a single connection.
type QueryConn struct {
	c connWithContext
}

// Close closes or returns the underlying connection. A pooled connection
// may flush buffered commands and drain their replies before it is returned.
// Errors are reported through the handler configured by SetErrorHandler.
func (q QueryConn) Close() {
	closeConn(q.c)
}

// Err reports why the underlying connection is unusable, or nil if it is healthy.
func (q QueryConn) Err() error {
	if q.c == nil {
		return errNoConn
	}
	return q.c.Err()
}

// Result holds a command reply or error for typed decoding.
type Result struct {
	value any
	isOk  bool
}

// Err returns the command error, if any.
func (r Result) Err() error {
	_, err := r.reply()
	return err
}

// Cmd executes the command and returns its reply for typed queries.
// A cluster connection follows redirects while establishing its initial binding.
func (q QueryConn) Cmd(command string, args ...any) Result {
	if q.c == nil {
		return Result{value: errNoConn}
	}
	if c, ok := q.c.(*clusterConn); ok && c.unbound() {
		retry := retryConn{c: c, maxAttempts: 4, tryAgainDelay: 25 * time.Millisecond}
		return receivedResult(retry.do(command, args...))
	}
	return receivedResult(q.c.Do(command, args...))
}

// CmdWithContext executes the command with cancellation.
func (q QueryConn) CmdWithContext(ctx context.Context, command string, args ...any) Result {
	if q.c == nil {
		return Result{value: errNoConn}
	}
	if err := ctx.Err(); err != nil {
		return Result{value: err}
	}
	return receivedResult(q.c.DoContext(ctx, command, args...))
}

var errNotClusterConn = errors.New("redigox: not a cluster connection")

// Bind selects the cluster node for keys in a pipeline or transaction.
func (q QueryConn) Bind(keys ...string) error {
	if c, ok := q.c.(*clusterConn); ok {
		return c.bindKeys(keys...)
	}
	return errNotClusterConn
}

// ReadOnly opts into reading from a replica before binding a cluster connection.
func (q QueryConn) ReadOnly() error {
	if c, ok := q.c.(*clusterConn); ok {
		return c.setReadOnly()
	}
	return errNotClusterConn
}

// Send writes a command to the connection's output buffer.
func (q QueryConn) Send(command string, args ...any) error {
	if q.c == nil {
		return errNoConn
	}
	return q.c.Send(command, args...)
}

// Flush sends buffered commands to the server.
func (q QueryConn) Flush() error {
	if q.c == nil {
		return errNoConn
	}
	return q.c.Flush()
}

// Receive reads the next reply and returns it for typed decoding.
func (q QueryConn) Receive() Result {
	if q.c == nil {
		return Result{value: errNoConn}
	}
	return receivedResult(q.c.Receive())
}

// ReceiveWithContext reads the next reply with cancellation.
func (q QueryConn) ReceiveWithContext(ctx context.Context) Result {
	if q.c == nil {
		return Result{value: errNoConn}
	}
	if err := ctx.Err(); err != nil {
		return Result{value: err}
	}
	return receivedResult(q.c.ReceiveContext(ctx))
}

func receivedResult(reply any, err error) Result {
	if err != nil {
		return Result{value: err}
	}
	return Result{value: reply, isOk: true}
}

func (r Result) reply() (any, error) {
	if r.isOk {
		return r.value, nil
	}
	if r.value == nil {
		return nil, errNoConn
	}
	return nil, r.value.(error)
}

// arrayReply distinguishes a null reply from an empty array.
func (r Result) arrayReply() ([]any, bool, error) {
	reply, err := r.reply()
	var values []any
	if err == nil {
		values, err = valuesReply(reply)
	}
	if errors.Is(err, ErrNil) {
		return nil, false, nil
	}
	return values, err == nil, err
}

// RedisType is a target for converting one Redis reply or one element of a
// collection.
type RedisType interface {
	int32 | int64 | float64 | bool | string | []byte | GeoPos
}

func convFunc[T RedisType]() func(any) (T, error) {
	var converter any
	switch any(*new(T)).(type) {
	case int32:
		converter = int32Reply
	case int64:
		converter = int64Reply
	case float64:
		converter = float64Reply
	case bool:
		converter = boolReply
	case string:
		converter = stringReply
	case []byte:
		converter = bytesReply
	case GeoPos:
		converter = positionReply
	default:
		panic("redigox: missing RedisType converter")
	}
	return converter.(func(any) (T, error))
}

// Get decodes the result to one value of type T.
// A null reply or ErrNil returns the zero value, false, and a nil error.
func (r Result) Get[T RedisType]() (T, bool, error) {
	reply, err := r.reply()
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

// GetSlice decodes an array and returns a presence flag for each item.
// A null item leaves the corresponding value at its zero value.
func (r Result) GetSlice[T RedisType]() ([]T, []bool, error) {
	values, ok, err := r.arrayReply()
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

// GetMap decodes an array of alternating keys and values. Null keys are
// rejected, and null values are stored as the zero value of V.
// A null reply returns an empty map.
func (r Result) GetMap[K interface {
	comparable
	RedisType
}, V RedisType]() (map[K]V, error) {
	values, _, err := r.arrayReply()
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

// GetT2 decodes two positional values and their presence flags.
func (r Result) GetT2[A, B RedisType]() (T2[A, B], [2]bool, error) {
	type R = T2[A, B]
	var result R
	var present [2]bool
	values, ok, err := r.arrayReply()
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

// GetT3 decodes three positional values and their presence flags.
func (r Result) GetT3[A, B, C RedisType]() (T3[A, B, C], [3]bool, error) {
	type R = T3[A, B, C]
	var result R
	var present [3]bool
	values, ok, err := r.arrayReply()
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

// GetT4 decodes four positional values and their presence flags.
func (r Result) GetT4[A, B, C, D RedisType]() (T4[A, B, C, D], [4]bool, error) {
	type R = T4[A, B, C, D]
	var result R
	var present [4]bool
	values, ok, err := r.arrayReply()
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

// GetT5 decodes five positional values and their presence flags.
func (r Result) GetT5[A, B, C, D, E RedisType]() (T5[A, B, C, D, E], [5]bool, error) {
	type R = T5[A, B, C, D, E]
	var result R
	var present [5]bool
	values, ok, err := r.arrayReply()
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

// GetT6 decodes six positional values and their presence flags.
func (r Result) GetT6[A, B, C, D, E, F RedisType]() (T6[A, B, C, D, E, F], [6]bool, error) {
	type R = T6[A, B, C, D, E, F]
	var result R
	var present [6]bool
	values, ok, err := r.arrayReply()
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

// GetT7 decodes seven positional values and their presence flags.
func (r Result) GetT7[A, B, C, D, E, F, G RedisType]() (T7[A, B, C, D, E, F, G], [7]bool, error) {
	type R = T7[A, B, C, D, E, F, G]
	var result R
	var present [7]bool
	values, ok, err := r.arrayReply()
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

// GetT8 decodes eight positional values and their presence flags.
func (r Result) GetT8[A, B, C, D, E, F, G, H RedisType]() (T8[A, B, C, D, E, F, G, H], [8]bool, error) {
	type R = T8[A, B, C, D, E, F, G, H]
	var result R
	var present [8]bool
	values, ok, err := r.arrayReply()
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

// GetT2Slice decodes each sub-array as a two-field tuple and pairs it with
// its presence flags.
func (r Result) GetT2Slice[A, B RedisType]() ([]T2[T2[A, B], [2]bool], error) {
	type R = T2[T2[A, B], [2]bool]
	values, ok, err := r.arrayReply()
	if !ok {
		return nil, err
	}

	convertA := convFunc[A]()
	convertB := convFunc[B]()
	result := make([]R, len(values))
	var errs []error
	for i, value := range values {
		items, err := valuesReply(value)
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

// GetT3Slice decodes each sub-array as a three-field tuple and pairs it with
// its presence flags.
func (r Result) GetT3Slice[A, B, C RedisType]() ([]T2[T3[A, B, C], [3]bool], error) {
	type R = T2[T3[A, B, C], [3]bool]
	values, ok, err := r.arrayReply()
	if !ok {
		return nil, err
	}

	convertA := convFunc[A]()
	convertB := convFunc[B]()
	convertC := convFunc[C]()
	result := make([]R, len(values))
	var errs []error
	for i, value := range values {
		items, err := valuesReply(value)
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

// GetT4Slice decodes each sub-array as a four-field tuple and pairs it with
// its presence flags.
func (r Result) GetT4Slice[A, B, C, D RedisType]() ([]T2[T4[A, B, C, D], [4]bool], error) {
	type R = T2[T4[A, B, C, D], [4]bool]
	values, ok, err := r.arrayReply()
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
		items, err := valuesReply(value)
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

// positionReply decodes one [longitude, latitude] entry from a GEOPOS reply.
func positionReply(reply any) (GeoPos, error) {
	values, err := valuesReply(reply)
	if err != nil {
		return GeoPos{}, err
	}
	if len(values) != 2 {
		return GeoPos{}, fmt.Errorf("redigox: expected 2 position fields, got %d", len(values))
	}
	lng, err := float64Reply(values[0])
	if err != nil {
		return GeoPos{}, fmt.Errorf("redigox: longitude: %w", err)
	}
	lat, err := float64Reply(values[1])
	if err != nil {
		return GeoPos{}, fmt.Errorf("redigox: latitude: %w", err)
	}
	return GeoPos{Lng: lng, Lat: lat}, nil
}
