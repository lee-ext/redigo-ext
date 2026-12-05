package redix

import (
	"slices"
)

// CmdEval prepares EVAL.
type CmdEval struct {
	conn        CmdConn
	script      string
	keyCount    int
	keysAndArgs []any
}

// EvalRaw prepares a Lua source command using the supplied key count.
func (q CmdConn) EvalRaw(script string, keyCount int, keysAndArgs ...any) CmdEval {
	return CmdEval{conn: q, script: script, keyCount: keyCount, keysAndArgs: slices.Clone(keysAndArgs)}
}

func (c CmdEval) Exec() BaseRes {
	return c.conn.Cmd("EVAL", cmdArgs([]any{c.script, c.keyCount}, c.keysAndArgs)...)
}

// CmdEvalSHA prepares EVALSHA.
type CmdEvalSHA struct {
	conn        CmdConn
	sha         string
	keyCount    int
	keysAndArgs []any
}

func (q CmdConn) EvalSHA(sha string, keyCount int, keysAndArgs ...any) CmdEvalSHA {
	return CmdEvalSHA{conn: q, sha: sha, keyCount: keyCount, keysAndArgs: slices.Clone(keysAndArgs)}
}

func (c CmdEvalSHA) Exec() BaseRes {
	return c.conn.Cmd("EVALSHA", cmdArgs([]any{c.sha, c.keyCount}, c.keysAndArgs)...)
}
