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

package redigox_test

import (
	"fmt"
	"reflect"
	"testing"

	"github.com/gomodule/redigo/redigox"
	"github.com/stretchr/testify/require"
)

type valueError struct {
	v   any
	err error
}

func ve(v any, err error) valueError {
	return valueError{v, err}
}

var replyTests = []struct {
	name     any
	actual   valueError
	expected valueError
}{
	{
		"values([v1, v2])",
		ve(redigox.Values([]any{[]byte("v1"), []byte("v2")})),
		ve([]any{[]byte("v1"), []byte("v2")}, nil),
	},
	{
		"values(nil)",
		ve(redigox.Values(nil)),
		ve([]any(nil), redigox.ErrNil),
	},
	{
		"float64(1.0)",
		ve(redigox.Float64([]byte("1.0"))),
		ve(float64(1.0), nil),
	},
	{
		"float64(nil)",
		ve(redigox.Float64(nil)),
		ve(float64(0.0), redigox.ErrNil),
	},
}

func TestReply(t *testing.T) {
	for _, rt := range replyTests {
		if rt.actual.err != rt.expected.err && rt.actual.err.Error() != rt.expected.err.Error() {
			t.Errorf("%s returned err %v, want %v", rt.name, rt.actual.err, rt.expected.err)
			continue
		}
		if !reflect.DeepEqual(rt.actual.v, rt.expected.v) {
			t.Errorf("%s=%+v, want %+v", rt.name, rt.actual.v, rt.expected.v)
		}
	}
}

func TestStreamMessageBytes(t *testing.T) {
	fields := []any{"field", []byte("value"), []byte("missing"), nil}
	reply := []any{"stream", []any{[]any{"1-0", fields}}}
	stream, err := redigox.Stream(reply)
	require.NoError(t, err)
	require.Equal(t, []redigox.StreamMsg{{
		ID:   "1-0",
		Data: [][]byte{[]byte("field"), []byte("value"), []byte("missing"), nil},
	}}, stream.Messages)

	fields[1] = int64(1)
	_, err = redigox.Stream(reply)
	require.ErrorContains(t, err, "redigox: stream message data field 1")
}

// dial wraps DialDefaultServer() with a more suitable function name for examples.
func dial() (redigox.Conn, error) {
	return redigox.DialDefaultServer()
}

func ExampleBool() {
	c, err := dial()
	if err != nil {
		fmt.Println(err)
		return
	}
	defer c.Close()

	if _, err = c.Do("SET", "foo", 1); err != nil {
		fmt.Println(err)
		return
	}
	reply, err := c.Do("EXISTS", "foo")
	if err != nil {
		fmt.Println(err)
		return
	}
	exists, err := redigox.Bool(reply)
	if err != nil {
		fmt.Println(err)
		return
	}

	fmt.Printf("%#v\n", exists)
	// Output:
	// true
}

func ExampleInt64() {
	c, err := dial()
	if err != nil {
		fmt.Println(err)
		return
	}
	defer c.Close()

	_, err = c.Do("SET", "k1", 1)
	if err != nil {
		fmt.Println(err)
		return
	}
	reply, err := c.Do("GET", "k1")
	if err != nil {
		fmt.Println(err)
		return
	}
	n, err := redigox.Int64(reply)
	if err != nil {
		fmt.Println(err)
		return
	}
	fmt.Printf("%#v\n", n)
	reply, err = c.Do("INCR", "k1")
	if err != nil {
		fmt.Println(err)
		return
	}
	n, err = redigox.Int64(reply)
	if err != nil {
		fmt.Println(err)
		return
	}
	fmt.Printf("%#v\n", n)
	// Output:
	// 1
	// 2
}

func ExampleCommand_QuerySlice() {
	c, err := dial()
	if err != nil {
		fmt.Println(err)
		return
	}
	defer c.Close()

	_, err = c.Do("SADD", "set_with_integers", 4, 5, 6)
	if err != nil {
		fmt.Println(err)
		return
	}
	ints, _, err := redigox.WrapConn(c).Cmd("SMEMBERS", "set_with_integers").QuerySlice[int64]()
	if err != nil {
		fmt.Println(err)
		return
	}
	fmt.Printf("%#v\n", ints)
	// Output:
	// []int64{4, 5, 6}
}

func ExampleString() {
	c, err := dial()
	if err != nil {
		fmt.Println(err)
		return
	}
	defer c.Close()

	_, err = c.Do("SET", "hello", "world")
	if err != nil {
		fmt.Println(err)
		return
	}
	reply, err := c.Do("GET", "hello")
	if err != nil {
		fmt.Println(err)
		return
	}
	s, err := redigox.String(reply)
	if err != nil {
		fmt.Println(err)
		return
	}
	fmt.Printf("%#v\n", s)
	// Output:
	// "world"
}
