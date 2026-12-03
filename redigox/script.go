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
func (q QueryConn) Eval(script *Script, keysAndArgs ...any) Result {
	return receivedResult(script.Do(q.c, keysAndArgs...))
}

// EvalWithContext is like Eval with cancellation.
func (q QueryConn) EvalWithContext(ctx context.Context, script *Script, keysAndArgs ...any) Result {
	return receivedResult(script.DoContext(ctx, q.c, keysAndArgs...))
}

// DoContext is like Do with cancellation.
func (s *Script) DoContext(ctx context.Context, c Conn, keysAndArgs ...any) (any, error) {
	if c == nil {
		return nil, errNoConn
	}
	return s.eval(func(command string, args ...any) (any, error) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		return DoContext(c, ctx, command, args...)
	}, keysAndArgs)
}

// Do evaluates the script. Under the covers, Do optimistically evaluates the
// script using the EVALSHA command. If the command fails because the script is
// not loaded, then Do evaluates the script using the EVAL command (thus
// causing the script to load).
func (s *Script) Do(c Conn, keysAndArgs ...any) (any, error) {
	if c == nil {
		return nil, errNoConn
	}
	return s.eval(c.Do, keysAndArgs)
}

func (s *Script) eval(do func(string, ...any) (any, error), keysAndArgs []any) (any, error) {
	if s == nil {
		return nil, errors.New("redigox: nil script")
	}
	reply, err := do("EVALSHA", s.args(s.hash, keysAndArgs)...)
	if err != nil && strings.HasPrefix(err.Error(), "NOSCRIPT ") {
		return do("EVAL", s.args(s.src, keysAndArgs)...)
	}
	return reply, err
}

// SendHash evaluates the script without waiting for the reply. The script is
// evaluated with the EVALSHA command. The application must ensure that the
// script is loaded by a previous call to Send, Do or Load methods.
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
