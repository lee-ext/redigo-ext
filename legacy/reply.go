//go:build ignore

// Copyright 2012 Gary Burd
//
// Licensed under the Apache License, Version 2.0 (the "License"): you may
// not use this file except in compliance with the License. You may obtain
// a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
// WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
// License for the specific language governing permissions and limitations
// under the License.

package legacy

/*
Legacy: platform-sized integer converter outside the query API.

// Int converts a command reply to an int as follows:
//
//	Reply type    Result
//	integer       int(reply), nil
//	bulk string   parsed reply, nil
//	nil           0, ErrNil
//	other         0, error
func Int(reply any) (int, error) {
	switch reply := reply.(type) {
	case int64:
		x := int(reply)
		if int64(x) != reply {
			return 0, strconv.ErrRange
		}
		return x, nil
	case []byte:
		n, err := strconv.ParseInt(string(reply), 10, 0)
		return int(n), err
	case nil:
		return 0, ErrNil
	case Error:
		return 0, reply
	}
	return 0, fmt.Errorf("redigo: unexpected type for Int, got type %T", reply)
}
*/

/*
Legacy: unsigned integer conversion outside the query API.

func errNegativeInt(v int64) error {
	return fmt.Errorf("redigo: unexpected negative value %v for Uint64", v)
}

// Uint64 converts a command reply to a uint64 as follows:
//
//	Reply type    Result
//	+integer      reply, nil
//	bulk string   parsed reply, nil
//	nil           0, ErrNil
//	other         0, error
func Uint64(reply any) (uint64, error) {
	switch reply := reply.(type) {
	case int64:
		if reply < 0 {
			return 0, errNegativeInt(reply)
		}
		return uint64(reply), nil
	case []byte:
		n, err := strconv.ParseUint(string(reply), 10, 64)
		return n, err
	case nil:
		return 0, ErrNil
	case Error:
		return 0, reply
	}
	return 0, fmt.Errorf("redigo: unexpected type for Uint64, got type %T", reply)
}
*/

/*
Legacy: inactive alias for Values, retained for reference.

// MultiBulk is a helper that converts an array command reply to a []any.
//
// Deprecated: Use Values instead.
func MultiBulk(reply any) ([]any, error) { return Values(reply) }
*/

/*
Legacy: slice conversions superseded by Command.QuerySlice or per-item conversion.

func sliceHelper(reply any, name string, makeSlice func(int), assign func(int, any) error) error {
	switch reply := reply.(type) {
	case []any:
		makeSlice(len(reply))
		for i := range reply {
			if reply[i] == nil {
				continue
			}
			if err := assign(i, reply[i]); err != nil {
				return err
			}
		}
		return nil
	case nil:
		return ErrNil
	case Error:
		return reply
	}
	return fmt.Errorf("redigo: unexpected type for %s, got type %T", name, reply)
}

// Float64s converts an array of bulk strings to a []float64.
// Null items become zero.
func Float64s(reply any) ([]float64, error) {
	var result []float64
	err := sliceHelper(reply, "Float64s", func(n int) { result = make([]float64, n) }, func(i int, v any) error {
		switch v := v.(type) {
		case []byte:
			f, err := strconv.ParseFloat(string(v), 64)
			result[i] = f
			return err
		case Error:
			return v
		default:
			return fmt.Errorf("redigo: unexpected element type for Float64s, got type %T", v)
		}
	})
	return result, err
}

// Strings converts an array of bulk or simple strings to a []string.
// Null items become empty strings.
func Strings(reply any) ([]string, error) {
	var result []string
	err := sliceHelper(reply, "Strings", func(n int) { result = make([]string, n) }, func(i int, v any) error {
		switch v := v.(type) {
		case string:
			result[i] = v
			return nil
		case []byte:
			result[i] = string(v)
			return nil
		case Error:
			return v
		default:
			return fmt.Errorf("redigo: unexpected element type for Strings, got type %T", v)
		}
	})
	return result, err
}
// ByteSlices converts an array of bulk strings to a [][]byte.
// Null items remain nil.
func ByteSlices(reply any) ([][]byte, error) {
	var result [][]byte
	err := sliceHelper(reply, "ByteSlices", func(n int) { result = make([][]byte, n) }, func(i int, v any) error {
		switch v := v.(type) {
		case []byte:
			result[i] = v
			return nil
		case Error:
			return v
		default:
			return fmt.Errorf("redigo: unexpected element type for ByteSlices, got type %T", v)
		}
	})
	return result, err
}
*/

/*
Legacy: integer slice and map helpers outside the query API.

// Int64s converts an array of integer replies or bulk strings to a []int64.
// Null items become zero.
func Int64s(reply any) ([]int64, error) {
	var result []int64
	err := sliceHelper(reply, "Int64s", func(n int) { result = make([]int64, n) }, func(i int, v any) error {
		switch v := v.(type) {
		case int64:
			result[i] = v
			return nil
		case []byte:
			n, err := strconv.ParseInt(string(v), 10, 64)
			result[i] = n
			return err
		case Error:
			return v
		default:
			return fmt.Errorf("redigo: unexpected element type for Int64s, got type %T", v)
		}
	})
	return result, err
}

// Ints converts an array of integer replies or bulk strings to a []int.
// Null items become zero.
func Ints(reply any) ([]int, error) {
	var result []int
	err := sliceHelper(reply, "Ints", func(n int) { result = make([]int, n) }, func(i int, v any) error {
		switch v := v.(type) {
		case int64:
			n := int(v)
			if int64(n) != v {
				return strconv.ErrRange
			}
			result[i] = n
			return nil
		case []byte:
			n, err := strconv.Atoi(string(v))
			result[i] = n
			return err
		case Error:
			return v
		default:
			return fmt.Errorf("redigo: unexpected element type for Ints, got type %T", v)
		}
	})
	return result, err
}

// mapHelper builds a map from the data in reply.
func mapHelper(reply any, name string, makeMap func(int), assign func(key string, value any) error) error {
	values, err := Values(reply)
	if err != nil {
		return err
	}

	if len(values)%2 != 0 {
		return fmt.Errorf("redigo: %s expects even number of values result, got %d", name, len(values))
	}

	makeMap(len(values) / 2)
	for i := 0; i < len(values); i += 2 {
		key, ok := values[i].([]byte)
		if !ok {
			return fmt.Errorf("redigo: %s key[%d] not a bulk string value, got %T", name, i, values[i])
		}

		if err := assign(string(key), values[i+1]); err != nil {
			return err
		}
	}

	return nil
}
*/

/*
Legacy: inactive map conversion helpers, retained for reference.

// StringMap is a helper that converts an array of strings (alternating key, value)
// into a map[string]string. The HGETALL and CONFIG GET commands return replies in this format.
// Requires an even number of values in result.
func StringMap(reply any) (map[string]string, error) {
	var result map[string]string
	err := mapHelper(reply, "StringMap",
		func(n int) {
			result = make(map[string]string, n)
		}, func(key string, v any) error {
			value, ok := v.([]byte)
			if !ok {
				return fmt.Errorf("redigo: StringMap for %q not a bulk string value, got %T", key, v)
			}

			result[key] = string(value)

			return nil
		},
	)

	return result, err
}

// IntMap is a helper that converts an array of strings (alternating key, value)
// into a map[string]int. The HGETALL commands return replies in this format.
// Requires an even number of values in result.
func IntMap(result any) (map[string]int, error) {
	var m map[string]int
	err := mapHelper(result, "IntMap",
		func(n int) {
			m = make(map[string]int, n)
		}, func(key string, v any) error {
			value, err := Int(v)
			if err != nil {
				return err
			}

			m[key] = value

			return nil
		},
	)

	return m, err
}

// Int64Map is a helper that converts an array of strings (alternating key, value)
// into a map[string]int64. The HGETALL commands return replies in this format.
// Requires an even number of values in result.
func Int64Map(result any) (map[string]int64, error) {
	var m map[string]int64
	err := mapHelper(result, "Int64Map",
		func(n int) {
			m = make(map[string]int64, n)
		}, func(key string, v any) error {
			value, err := Int64(v)
			if err != nil {
				return err
			}

			m[key] = value

			return nil
		},
	)

	return m, err
}

*/

/*
Legacy: reply conversions outside the query API, retained for reference.

// Float64Map is a helper that converts an array of strings (alternating key, value)
// into a map[string]float64. The HGETALL commands return replies in this format.
// Requires an even number of values in result.
func Float64Map(result any) (map[string]float64, error) {
	var m map[string]float64
	err := mapHelper(result, "Float64Map",
		func(n int) {
			m = make(map[string]float64, n)
		}, func(key string, v any) error {
			value, err := Float64(v)
			if err != nil {
				return err
			}

			m[key] = value

			return nil
		},
	)

	return m, err
}

// Positions is a helper that converts an array of positions (lat, long)
// into a [][2]float64. The GEOPOS command returns replies in this format.
func Positions(result any) ([]*[2]float64, error) {
	values, err := Values(result)
	if err != nil {
		return nil, err
	}
	positions := make([]*[2]float64, len(values))
	for i := range values {
		if values[i] == nil {
			continue
		}

		p, ok := values[i].([]any)
		if !ok {
			return nil, fmt.Errorf("redigo: unexpected element type for interface slice, got type %T", values[i])
		}

		if len(p) != 2 {
			return nil, fmt.Errorf("redigo: unexpected number of values for a member position, got %d", len(p))
		}

		lat, err := Float64(p[0])
		if err != nil {
			return nil, err
		}

		long, err := Float64(p[1])
		if err != nil {
			return nil, err
		}

		positions[i] = &[2]float64{lat, long}
	}
	return positions, nil
}

// Uint64s converts an array of uint64 values or bulk strings to a []uint64.
// Null items become zero.
func Uint64s(reply any) ([]uint64, error) {
	var result []uint64
	err := sliceHelper(reply, "Uint64s", func(n int) { result = make([]uint64, n) }, func(i int, v any) error {
		switch v := v.(type) {
		case uint64:
			result[i] = v
			return nil
		case []byte:
			n, err := strconv.ParseUint(string(v), 10, 64)
			result[i] = n
			return err
		case Error:
			return v
		default:
			return fmt.Errorf("redigo: unexpected element type for Uint64s, got type %T", v)
		}
	})
	return result, err
}

// Uint64Map is a helper that converts an array of strings (alternating key, value)
// into a map[string]uint64. The HGETALL commands return replies in this format.
// Requires an even number of values in result.
func Uint64Map(result any) (map[string]uint64, error) {
	var m map[string]uint64
	err := mapHelper(result, "Uint64Map",
		func(n int) {
			m = make(map[string]uint64, n)
		}, func(key string, v any) error {
			value, err := Uint64(v)
			if err != nil {
				return err
			}

			m[key] = value

			return nil
		},
	)

	return m, err
}

// SlowLogs is a helper that parse the SLOWLOG GET command output and
// return the array of SlowLog
func SlowLogs(result any) ([]SlowLog, error) {
	rawLogs, err := Values(result)
	if err != nil {
		return nil, err
	}
	logs := make([]SlowLog, len(rawLogs))
	for i, e := range rawLogs {
		rawLog, ok := e.([]any)
		if !ok {
			return nil, fmt.Errorf("redigo: slowlog element is not an array, got %T", e)
		}

		var log SlowLog
		if len(rawLog) < 4 {
			return nil, fmt.Errorf("redigo: slowlog element has %d elements, expected at least 4", len(rawLog))
		}

		log.ID, ok = rawLog[0].(int64)
		if !ok {
			return nil, fmt.Errorf("redigo: slowlog element[0] not an int64, got %T", rawLog[0])
		}

		timestamp, ok := rawLog[1].(int64)
		if !ok {
			return nil, fmt.Errorf("redigo: slowlog element[1] not an int64, got %T", rawLog[1])
		}

		log.Time = time.Unix(timestamp, 0)
		duration, ok := rawLog[2].(int64)
		if !ok {
			return nil, fmt.Errorf("redigo: slowlog element[2] not an int64, got %T", rawLog[2])
		}

		log.ExecutionTime = time.Duration(duration) * time.Microsecond

		log.Args, err = Strings(rawLog[3])
		if err != nil {
			return nil, fmt.Errorf("redigo: slowlog element[3] is not array of strings: %w", err)
		}

		if len(rawLog) >= 6 {
			log.ClientAddr, err = String(rawLog[4])
			if err != nil {
				return nil, fmt.Errorf("redigo: slowlog element[4] is not a string: %w", err)
			}

			log.ClientName, err = String(rawLog[5])
			if err != nil {
				return nil, fmt.Errorf("redigo: slowlog element[5] is not a string: %w", err)
			}
		}
		logs[i] = log
	}
	return logs, nil
}

// Latencies is a helper that parses the LATENCY LATEST command output and
// return the slice of Latency values.
func Latencies(result any) ([]Latency, error) {
	rawLatencies, err := Values(result)
	if err != nil {
		return nil, err
	}

	latencies := make([]Latency, len(rawLatencies))
	for i, e := range rawLatencies {
		rawLatency, ok := e.([]any)
		if !ok {
			return nil, fmt.Errorf("redigo: latencies element is not slice, got %T", e)
		}

		var event Latency
		if len(rawLatency) != 4 {
			return nil, fmt.Errorf("redigo: latencies element has %d elements, expected 4", len(rawLatency))
		}

		event.Name, err = String(rawLatency[0])
		if err != nil {
			return nil, fmt.Errorf("redigo: latencies element[0] is not a string: %w", err)
		}

		timestamp, ok := rawLatency[1].(int64)
		if !ok {
			return nil, fmt.Errorf("redigo: latencies element[1] not an int64, got %T", rawLatency[1])
		}

		event.Time = time.Unix(timestamp, 0)

		latestDuration, ok := rawLatency[2].(int64)
		if !ok {
			return nil, fmt.Errorf("redigo: latencies element[2] not an int64, got %T", rawLatency[2])
		}

		event.Latest = time.Duration(latestDuration) * time.Millisecond

		maxDuration, ok := rawLatency[3].(int64)
		if !ok {
			return nil, fmt.Errorf("redigo: latencies element[3] not an int64, got %T", rawLatency[3])
		}

		event.Max = time.Duration(maxDuration) * time.Millisecond

		latencies[i] = event
	}

	return latencies, nil
}

// LatencyHistories is a helper that parse the LATENCY HISTORY command output and
// returns a LatencyHistory slice.
func LatencyHistories(result any) ([]LatencyHistory, error) {
	rawLogs, err := Values(result)
	if err != nil {
		return nil, err
	}

	latencyHistories := make([]LatencyHistory, len(rawLogs))
	for i, e := range rawLogs {
		rawLog, ok := e.([]any)
		if !ok {
			return nil, fmt.Errorf("redigo: latency history element is not an slice, got %T", e)
		}

		var event LatencyHistory
		timestamp, ok := rawLog[0].(int64)
		if !ok {
			return nil, fmt.Errorf("redigo: latency history element[0] not an int64, got %T", rawLog[0])
		}

		event.Time = time.Unix(timestamp, 0)

		duration, ok := rawLog[1].(int64)
		if !ok {
			return nil, fmt.Errorf("redigo: latency history element[1] not an int64, got %T", rawLog[1])
		}

		event.ExecutionTime = time.Duration(duration) * time.Millisecond

		latencyHistories[i] = event
	}

	return latencyHistories, nil
}
*/

/*
Legacy: decoded-any reply wrappers retired when the RESP readers moved to Data.

import (
	"errors"
	"fmt"
	"math"
	"math/big"
	"strconv"
	"strings"
)

// ErrNil indicates that a reply value is nil.
var ErrNil = errors.New("redigox: nil returned")

// dataReply re-encodes replies from the existing connection decoder on demand.
// A reply already held as Data can be used directly.
func dataReply(reply any) (Data, error) {
	switch reply := reply.(type) {
	case nil:
		return Data{}, ErrNil
	case Error:
		return Data{}, reply
	case Data:
		kind := reply.Kind()
		if kind == KindNull || kind == KindInvalid || kind == KindSimpleErr || kind == KindBulkErr {
			return Data{}, reply.convErr(kind, "Data")
		}
		return reply, nil
	}
	raw, err := appendDataReply(nil, reply, 0)
	if err != nil {
		return Data{}, err
	}
	return Data{raw: raw}, nil
}

func appendDataReply(raw []byte, reply any, depth int) ([]byte, error) {
	if depth > maxRESPDepth {
		return nil, protocolError("reply nesting is too deep")
	}
	switch reply := reply.(type) {
	case nil:
		return append(raw, "_\r\n"...), nil
	case string:
		if strings.ContainsAny(reply, "\r\n") {
			return appendDataBlob(raw, KindBulkStr, []byte(reply)), nil
		}
		raw = append(raw, '+')
		raw = append(raw, reply...)
		return append(raw, '\r', '\n'), nil
	case Error:
		if strings.ContainsAny(string(reply), "\r\n") {
			return appendDataBlob(raw, KindBulkErr, []byte(reply)), nil
		}
		raw = append(raw, '-')
		raw = append(raw, reply...)
		return append(raw, '\r', '\n'), nil
	case []byte:
		return appendDataBlob(raw, KindBulkStr, reply), nil
	case int64:
		raw = strconv.AppendInt(append(raw, ':'), reply, 10)
		return append(raw, '\r', '\n'), nil
	case float64:
		switch {
		case math.IsInf(reply, 1):
			return append(raw, ",inf\r\n"...), nil
		case math.IsInf(reply, -1):
			return append(raw, ",-inf\r\n"...), nil
		case math.IsNaN(reply):
			return append(raw, ",nan\r\n"...), nil
		}
		raw = strconv.AppendFloat(append(raw, ','), reply, 'g', -1, 64)
		return append(raw, '\r', '\n'), nil
	case bool:
		if reply {
			return append(raw, "#t\r\n"...), nil
		}
		return append(raw, "#f\r\n"...), nil
	case *big.Int:
		if reply != nil {
			raw = reply.Append(append(raw, '('), 10)
			return append(raw, '\r', '\n'), nil
		}
	case []any:
		return appendDataItems(raw, KindArray, len(reply), reply, depth)
	case resp3Set:
		return appendDataItems(raw, KindSet, len(reply), reply, depth)
	case resp3Push:
		return appendDataItems(raw, KindPush, len(reply), reply, depth)
	case resp3Attributed:
		if len(reply.Attributes)%2 != 0 {
			return nil, protocolError("RESP attributes have an unmatched key")
		}
		raw, err := appendDataItems(raw, KindAttributes, len(reply.Attributes)/2, reply.Attributes, depth)
		if err != nil {
			return nil, err
		}
		return appendDataReply(raw, reply.Value, depth+1)
	case resp3Verbatim:
		if len(reply.Format) != 3 {
			return nil, protocolError("invalid RESP verbatim string")
		}
		raw = appendDataHeader(raw, KindVerbatimStr, len(reply.Data)+4)
		raw = append(append(raw, reply.Format...), ':')
		return append(append(raw, reply.Data...), '\r', '\n'), nil
	case Data:
		if reply.Kind() != KindInvalid {
			return append(raw, reply.raw...), nil
		}
	}
	return nil, fmt.Errorf("redigox: cannot convert reply type %T to Data", reply)
}

func appendDataItems(raw []byte, kind DataKind, count int, items []any, depth int) ([]byte, error) {
	raw = appendDataHeader(raw, kind, count)
	for _, item := range items {
		var err error
		raw, err = appendDataReply(raw, item, depth+1)
		if err != nil {
			return nil, err
		}
	}
	return raw, nil
}

func appendDataBlob(raw []byte, kind DataKind, payload []byte) []byte {
	raw = appendDataHeader(raw, kind, len(payload))
	return append(append(raw, payload...), '\r', '\n')
}

func appendDataHeader(raw []byte, kind DataKind, length int) []byte {
	raw = strconv.AppendInt(append(raw, byte(kind)), int64(length), 10)
	return append(raw, '\r', '\n')
}

// int32Reply converts an integer reply, returning strconv.ErrRange outside the int32 range.
func int32Reply(reply any) (int32, error) {
	value, err := int64Reply(reply)
	if err != nil {
		return 0, err
	}
	if value < math.MinInt32 || value > math.MaxInt32 {
		return 0, strconv.ErrRange
	}
	return int32(value), nil
}

// int64Reply converts a command reply to an int64 as follows:
//
//	Reply type    Result
//	integer       reply, nil
//	bulk string   parsed reply, nil
//	Data          reply.ToInt64()
//	nil           0, ErrNil
//	other         0, error
func int64Reply(reply any) (int64, error) {
	switch reply := reply.(type) {
	case int64:
		return reply, nil
	case Data:
		return reply.ToInt64()
	case []byte:
		n, err := strconv.ParseInt(string(reply), 10, 64)
		return n, err
	case nil:
		return 0, ErrNil
	case Error:
		return 0, reply
	}
	return 0, fmt.Errorf("redigox: unexpected type for Int64, got type %T", reply)
}

// float64Reply converts a command reply to a float64 as follows:
//
//	Reply type    Result
//	double        reply, nil
//	bulk string   parsed reply, nil
//	Data          reply.ToFloat64()
//	nil           0, ErrNil
//	other         0, error
func float64Reply(reply any) (float64, error) {
	switch reply := reply.(type) {
	case float64:
		return reply, nil
	case Data:
		return reply.ToFloat64()
	case []byte:
		n, err := strconv.ParseFloat(string(reply), 64)
		return n, err
	case nil:
		return 0, ErrNil
	case Error:
		return 0, reply
	}
	return 0, fmt.Errorf("redigox: unexpected type for Float64, got type %T", reply)
}

// stringReply converts a command reply to a string as follows:
//
//	Reply type      Result
//	bulk string     string(reply), nil
//	simple string   reply, nil
//	Data            reply.ToString()
//	nil             "",  ErrNil
//	other           "",  error
func stringReply(reply any) (string, error) {
	switch reply := reply.(type) {
	case Data:
		return reply.ToString()
	case []byte:
		return string(reply), nil
	case string:
		return reply, nil
	case nil:
		return "", ErrNil
	case Error:
		return "", reply
	}
	return "", fmt.Errorf("redigox: unexpected type for String, got type %T", reply)
}

// bytesReply converts a command reply to a byte slice as follows:
//
//	Reply type      Result
//	bulk string     reply, nil
//	simple string   []byte(reply), nil
//	Data            reply.ToBytes()
//	nil             nil, ErrNil
//	other           nil, error
func bytesReply(reply any) ([]byte, error) {
	switch reply := reply.(type) {
	case Data:
		return reply.ToBytes()
	case []byte:
		return reply, nil
	case string:
		return []byte(reply), nil
	case nil:
		return nil, ErrNil
	case Error:
		return nil, reply
	}
	return nil, fmt.Errorf("redigox: unexpected type for Bytes, got type %T", reply)
}

// boolReply converts a command reply to a bool as follows:
//
//	Reply type      Result
//	boolean         reply, nil
//	integer         value != 0, nil
//	bulk string     strconv.ParseBool(reply)
//	Data            reply.ToBool()
//	nil             false, ErrNil
//	other           false, error
func boolReply(reply any) (bool, error) {
	switch reply := reply.(type) {
	case bool:
		return reply, nil
	case Data:
		return reply.ToBool()
	case int64:
		return reply != 0, nil
	case []byte:
		return strconv.ParseBool(string(reply))
	case nil:
		return false, ErrNil
	case Error:
		return false, reply
	}
	return false, fmt.Errorf("redigox: unexpected type for Bool, got type %T", reply)
}

// valuesReply converts a command reply to a slice of reply values as follows:
//
//	Reply type      Result
//	array           reply, nil
//	nil             nil, ErrNil
//	other           nil, error
func valuesReply(reply any) ([]any, error) {
	switch reply := reply.(type) {
	case []any:
		return reply, nil
	case nil:
		return nil, ErrNil
	case Error:
		return nil, reply
	}
	return nil, fmt.Errorf("redigox: unexpected type for Values, got type %T", reply)
}

*/
