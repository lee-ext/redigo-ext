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

package redigox

import (
	"errors"
	"fmt"
	"math"
	"strconv"
)

// ErrNil indicates that a reply value is nil.
var ErrNil = errors.New("redigox: nil returned")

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
//	nil           0, ErrNil
//	other         0, error
func int64Reply(reply any) (int64, error) {
	switch reply := reply.(type) {
	case int64:
		return reply, nil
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
//	bulk string   parsed reply, nil
//	nil           0, ErrNil
//	other         0, error
func float64Reply(reply any) (float64, error) {
	switch reply := reply.(type) {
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
//	nil             "",  ErrNil
//	other           "",  error
func stringReply(reply any) (string, error) {
	switch reply := reply.(type) {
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
//	nil             nil, ErrNil
//	other           nil, error
func bytesReply(reply any) ([]byte, error) {
	switch reply := reply.(type) {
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
//	integer         value != 0, nil
//	bulk string     strconv.ParseBool(reply)
//	nil             false, ErrNil
//	other           false, error
func boolReply(reply any) (bool, error) {
	switch reply := reply.(type) {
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
