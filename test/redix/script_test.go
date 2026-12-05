//go:build redix_whitebox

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

package redix

import (
	"context"
	"crypto/rand"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
)

func ExampleScript() {
	script := NewScript(1, `return redis.call('get', KEYS[1])`)
	raw, err := dial("tcp", "127.0.0.1:6379")
	if err != nil {
		fmt.Println(err)
		return
	}
	conn := CmdConn{conn: raw, ctx: baseCtx()}
	defer conn.Close()

	value, present, err := conn.Eval(script, "foo").Get[string]()
	if err != nil {
		fmt.Println(err)
		return
	}
	if present {
		fmt.Println(value)
	}
}

func TestScript(t *testing.T) {
	raw, err := DialDefaultServer()
	require.NoError(t, err)
	conn := CmdConn{conn: raw, ctx: baseCtx()}
	defer conn.Close()

	script := NewScript(2, "--"+rand.Text()+"\nreturn {KEYS[1], KEYS[2], ARGV[1], ARGV[2]}")
	args := []any{"key1", "key2", "arg1", "arg2"}
	want := []string{"key1", "key2", "arg1", "arg2"}

	values, present, err := conn.Eval(script, args...).MGet[string]()
	require.NoError(t, err)
	require.Equal(t, want, values)
	require.Equal(t, []bool{true, true, true, true}, present)

	require.NoError(t, script.Load(conn))
	require.NoError(t, script.SendHash(conn, args...))
	require.NoError(t, script.Send(conn, args...))
	require.NoError(t, conn.Flush())
	for range 2 {
		values, present, err = conn.Receive().MGet[string]()
		require.NoError(t, err)
		require.Equal(t, want, values)
		require.Equal(t, []bool{true, true, true, true}, present)
	}
}

func TestEval(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	raw, err := DialDefaultServerContext(ctx)
	require.NoError(t, err)
	conn := CmdConn{conn: raw, ctx: ctx}
	defer conn.Close()

	script := NewScript(-1, "--"+rand.Text()+"\nreturn {KEYS[1], tonumber(ARGV[1])}")
	key := "lua:test"
	hasScript, present, err := conn.Cmd("SCRIPT", "EXISTS", script.Hash()).MGet[bool]()
	require.NoError(t, err)
	require.Equal(t, []bool{false}, hasScript)
	require.Equal(t, []bool{true}, present)

	tuple, fields, err := conn.Eval(script, 1, key, "42").GetT2[string, int64]()
	require.NoError(t, err)
	require.Equal(t, [2]bool{true, true}, fields)
	require.Equal(t, T2[string, int64]{V0: key, V1: 42}, tuple)

	hasScript, _, err = conn.Cmd("SCRIPT", "EXISTS", script.Hash()).MGet[bool]()
	require.NoError(t, err)
	require.Equal(t, []bool{true}, hasScript)

	tuple, fields, err = conn.Eval(script, 1, key, "43").GetT2[string, int64]()
	require.NoError(t, err)
	require.Equal(t, [2]bool{true, true}, fields)
	require.Equal(t, T2[string, int64]{V0: key, V1: 43}, tuple)

	cancel()
	_, _, err = conn.Eval(script, 1, key, "44").GetT2[string, int64]()
	require.ErrorIs(t, err, context.Canceled)
	require.NoError(t, conn.Err())
}
