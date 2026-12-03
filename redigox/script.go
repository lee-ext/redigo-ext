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
	"context"
	"crypto/sha1"
	"encoding/hex"
	"errors"
	"strings"
)

// Script encapsulates the source, hash and key count for a Lua script. See
// http://redis.io/commands/eval for information on scripts in Redis.
type Script struct {
	keyCount int
	src      string
	hash     string
}

var errNilScript = errors.New("redigox: nil script")

// NewScript returns a new script object. If keyCount is greater than or equal
// to zero, then the count is automatically inserted in the EVAL command
// argument list. If keyCount is negative, pass the count before the keys and
// arguments when executing or sending the script.
func NewScript(keyCount int, src string) *Script {
	hash := sha1.Sum([]byte(src))
	return &Script{keyCount: keyCount, src: src, hash: hex.EncodeToString(hash[:])}
}

func (s *Script) args(spec string, keysAndArgs []any) []any {
	args := make([]any, 1, len(keysAndArgs)+2)
	args[0] = spec
	if s.keyCount >= 0 {
		args = append(args, s.keyCount)
	}
	return append(args, keysAndArgs...)
}

// Hash returns the script hash.
func (s *Script) Hash() string {
	return s.hash
}

// Eval executes a Lua script and returns its reply for typed queries.
// It tries EVALSHA first and falls back to EVAL on a NOSCRIPT reply.
func (q QueryConn) Eval(script *Script, keysAndArgs ...any) Result {
	if q.c == nil {
		return Result{value: errNoConn}
	}
	if script == nil {
		return Result{value: errNilScript}
	}
	reply, err := q.c.Do("EVALSHA", script.args(script.hash, keysAndArgs)...)
	if err != nil && strings.HasPrefix(err.Error(), "NOSCRIPT ") {
		return receivedResult(q.c.Do("EVAL", script.args(script.src, keysAndArgs)...))
	}
	return receivedResult(reply, err)
}

// EvalWithContext is like Eval with cancellation.
func (q QueryConn) EvalWithContext(ctx context.Context, script *Script, keysAndArgs ...any) Result {
	if q.c == nil {
		return Result{value: errNoConn}
	}
	if script == nil {
		return Result{value: errNilScript}
	}
	if err := ctx.Err(); err != nil {
		return Result{value: err}
	}
	conn, ok := q.c.(ConnWithContext)
	if !ok {
		return Result{value: errContextNotSupported}
	}
	reply, err := conn.DoContext(ctx, "EVALSHA", script.args(script.hash, keysAndArgs)...)
	if err == nil || !strings.HasPrefix(err.Error(), "NOSCRIPT ") {
		return receivedResult(reply, err)
	}
	if err := ctx.Err(); err != nil {
		return Result{value: err}
	}
	return receivedResult(conn.DoContext(ctx, "EVAL", script.args(script.src, keysAndArgs)...))
}

// SendHash evaluates the script without waiting for the reply. The script is
// evaluated with the EVALSHA command. The application must ensure that the
// script is loaded by a previous call to Send, QueryConn.Eval, or Load.
func (s *Script) SendHash(c Conn, keysAndArgs ...any) error {
	return c.Send("EVALSHA", s.args(s.hash, keysAndArgs)...)
}

// Send evaluates the script without waiting for the reply.
func (s *Script) Send(c Conn, keysAndArgs ...any) error {
	return c.Send("EVAL", s.args(s.src, keysAndArgs)...)
}

// Load loads the script without evaluating it.
func (s *Script) Load(c Conn) error {
	_, err := c.Do("SCRIPT", "LOAD", s.src)
	return err
}
