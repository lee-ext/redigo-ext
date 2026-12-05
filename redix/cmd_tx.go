package redix

import (
	"slices"
)

// CmdWatch prepares WATCH.
type CmdWatch struct {
	conn CmdConn
	keys []string
}

func (q CmdConn) Watch(keys ...string) CmdWatch {
	return CmdWatch{conn: q, keys: slices.Clone(keys)}
}

func (c CmdWatch) Exec() OneRes {
	return OneRes{base: c.conn.Cmd("WATCH", cmdArgs(nil, c.keys)...)}
}

// CmdUnwatch prepares UNWATCH.
type CmdUnwatch struct{ conn CmdConn }

func (q CmdConn) Unwatch() CmdUnwatch {
	return CmdUnwatch{conn: q}
}

func (c CmdUnwatch) Exec() OneRes {
	return OneRes{base: c.conn.Cmd("UNWATCH")}
}

// CmdMulti prepares MULTI.
type CmdMulti struct{ conn CmdConn }

func (q CmdConn) Multi() CmdMulti {
	return CmdMulti{conn: q}
}

func (c CmdMulti) Exec() OneRes {
	return OneRes{base: c.conn.Cmd("MULTI")}
}

// CmdExecTransaction prepares EXEC.
type CmdExecTransaction struct{ conn CmdConn }

func (q CmdConn) ExecTransaction() CmdExecTransaction {
	return CmdExecTransaction{conn: q}
}

func (c CmdExecTransaction) Exec() MGetRes {
	return MGetRes{base: c.conn.Cmd("EXEC")}
}

// CmdDiscard prepares DISCARD.
type CmdDiscard struct{ conn CmdConn }

func (q CmdConn) Discard() CmdDiscard {
	return CmdDiscard{conn: q}
}

func (c CmdDiscard) Exec() OneRes {
	return OneRes{base: c.conn.Cmd("DISCARD")}
}
