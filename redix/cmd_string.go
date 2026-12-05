package redix

import (
	"slices"
)

// CmdSet holds the key, value, and options for a SET command. Each option
// method returns a copy. The last write condition and expiration take effect.
type CmdSet struct {
	conn      CmdConn
	key       string
	value     any
	condition string
	expiry    string
	ttl       int64
	get       bool
}

// Set prepares a SET command for key and value.
func (q CmdConn) Set(key string, value any) CmdSet {
	return CmdSet{conn: q, key: key, value: value}
}

// NX sets the value only if the key does not exist.
func (s CmdSet) NX() CmdSet {
	s.condition = "NX"
	return s
}

// XX sets the value only if the key exists.
func (s CmdSet) XX() CmdSet {
	s.condition = "XX"
	return s
}

// EX sets the expiration in seconds.
func (s CmdSet) EX(seconds int64) CmdSet { return s.withExpiry("EX", seconds) }

// PX sets the expiration in milliseconds.
func (s CmdSet) PX(milliseconds int64) CmdSet { return s.withExpiry("PX", milliseconds) }

// EXAT sets the expiration as a Unix timestamp in seconds.
func (s CmdSet) EXAT(seconds int64) CmdSet { return s.withExpiry("EXAT", seconds) }

// PXAT sets the expiration as a Unix timestamp in milliseconds.
func (s CmdSet) PXAT(milliseconds int64) CmdSet { return s.withExpiry("PXAT", milliseconds) }

// KeepTTL retains the key's existing expiration.
func (s CmdSet) KeepTTL() CmdSet { return s.withExpiry("KEEPTTL", 0) }

func (s CmdSet) withExpiry(option string, n int64) CmdSet {
	s.expiry, s.ttl = option, n
	return s
}

// Get returns the key's previous value as the SET reply.
func (s CmdSet) Get() CmdSet {
	s.get = true
	return s
}

// Exec sends SET on the connection used to build it.
func (s CmdSet) Exec() OneRes {
	args := make([]any, 2, 6)
	args[0], args[1] = s.key, s.value
	if s.condition != "" {
		args = append(args, s.condition)
	}
	if s.get {
		args = append(args, "GET")
	}
	if s.expiry != "" {
		args = append(args, s.expiry)
		if s.expiry != "KEEPTTL" {
			args = append(args, s.ttl)
		}
	}
	return OneRes{base: s.conn.Cmd("SET", args...)}
}

// Strings.

// CmdGet prepares GET.
type CmdGet struct {
	conn CmdConn
	key  string
}

func (q CmdConn) Get(key string) CmdGet {
	return CmdGet{conn: q, key: key}
}

func (c CmdGet) Exec() OneRes {
	return OneRes{base: c.conn.Cmd("GET", []any{c.key}...)}
}

// CmdGetDel prepares GETDEL.
type CmdGetDel struct {
	conn CmdConn
	key  string
}

func (q CmdConn) GetDel(key string) CmdGetDel {
	return CmdGetDel{conn: q, key: key}
}

func (c CmdGetDel) Exec() OneRes {
	return OneRes{base: c.conn.Cmd("GETDEL", []any{c.key}...)}
}

// CmdGetEx prepares GETEX.
type CmdGetEx struct {
	conn    CmdConn
	key     string
	options []any
}

func (q CmdConn) GetEx(key string, options ...any) CmdGetEx {
	return CmdGetEx{conn: q, key: key, options: slices.Clone(options)}
}

func (c CmdGetEx) Exec() OneRes {
	return OneRes{base: c.conn.Cmd("GETEX", cmdArgs([]any{c.key}, c.options)...)}
}

// CmdMGet prepares MGET.
type CmdMGet struct {
	conn CmdConn
	keys []string
}

func (q CmdConn) MGet(keys ...string) CmdMGet {
	return CmdMGet{conn: q, keys: slices.Clone(keys)}
}

func (c CmdMGet) Exec() MGetRes {
	return MGetRes{base: c.conn.Cmd("MGET", cmdArgs(nil, c.keys)...)}
}

// CmdMSet prepares MSET.
type CmdMSet struct {
	conn  CmdConn
	pairs []any
}

func (q CmdConn) MSet(pairs ...any) CmdMSet {
	return CmdMSet{conn: q, pairs: slices.Clone(pairs)}
}

func (c CmdMSet) Exec() OneRes {
	return OneRes{base: c.conn.Cmd("MSET", cmdArgs(nil, c.pairs)...)}
}

// CmdMSetNX prepares MSETNX.
type CmdMSetNX struct {
	conn  CmdConn
	pairs []any
}

func (q CmdConn) MSetNX(pairs ...any) CmdMSetNX {
	return CmdMSetNX{conn: q, pairs: slices.Clone(pairs)}
}

func (c CmdMSetNX) Exec() OneRes {
	return OneRes{base: c.conn.Cmd("MSETNX", cmdArgs(nil, c.pairs)...)}
}

// CmdIncr prepares INCR.
type CmdIncr struct {
	conn CmdConn
	key  string
}

func (q CmdConn) Incr(key string) CmdIncr {
	return CmdIncr{conn: q, key: key}
}

func (c CmdIncr) Exec() OneRes {
	return OneRes{base: c.conn.Cmd("INCR", []any{c.key}...)}
}

// CmdIncrBy prepares INCRBY.
type CmdIncrBy struct {
	conn   CmdConn
	key    string
	amount int64
}

func (q CmdConn) IncrBy(key string, amount int64) CmdIncrBy {
	return CmdIncrBy{conn: q, key: key, amount: amount}
}

func (c CmdIncrBy) Exec() OneRes {
	return OneRes{base: c.conn.Cmd("INCRBY", []any{c.key, c.amount}...)}
}

// CmdIncrByFloat prepares INCRBYFLOAT.
type CmdIncrByFloat struct {
	conn   CmdConn
	key    string
	amount float64
}

func (q CmdConn) IncrByFloat(key string, amount float64) CmdIncrByFloat {
	return CmdIncrByFloat{conn: q, key: key, amount: amount}
}

func (c CmdIncrByFloat) Exec() OneRes {
	return OneRes{base: c.conn.Cmd("INCRBYFLOAT", []any{c.key, c.amount}...)}
}

// CmdDecr prepares DECR.
type CmdDecr struct {
	conn CmdConn
	key  string
}

func (q CmdConn) Decr(key string) CmdDecr {
	return CmdDecr{conn: q, key: key}
}

func (c CmdDecr) Exec() OneRes {
	return OneRes{base: c.conn.Cmd("DECR", []any{c.key}...)}
}

// CmdDecrBy prepares DECRBY.
type CmdDecrBy struct {
	conn   CmdConn
	key    string
	amount int64
}

func (q CmdConn) DecrBy(key string, amount int64) CmdDecrBy {
	return CmdDecrBy{conn: q, key: key, amount: amount}
}

func (c CmdDecrBy) Exec() OneRes {
	return OneRes{base: c.conn.Cmd("DECRBY", []any{c.key, c.amount}...)}
}

// CmdAppend prepares APPEND.
type CmdAppend struct {
	conn  CmdConn
	key   string
	value any
}

func (q CmdConn) Append(key string, value any) CmdAppend {
	return CmdAppend{conn: q, key: key, value: value}
}

func (c CmdAppend) Exec() OneRes {
	return OneRes{base: c.conn.Cmd("APPEND", []any{c.key, c.value}...)}
}

// CmdStrLen prepares STRLEN.
type CmdStrLen struct {
	conn CmdConn
	key  string
}

func (q CmdConn) StrLen(key string) CmdStrLen {
	return CmdStrLen{conn: q, key: key}
}

func (c CmdStrLen) Exec() OneRes {
	return OneRes{base: c.conn.Cmd("STRLEN", []any{c.key}...)}
}

// CmdGetRange prepares GETRANGE.
type CmdGetRange struct {
	conn  CmdConn
	key   string
	start int64
	stop  int64
}

func (q CmdConn) GetRange(key string, start, stop int64) CmdGetRange {
	return CmdGetRange{conn: q, key: key, start: start, stop: stop}
}

func (c CmdGetRange) Exec() OneRes {
	return OneRes{base: c.conn.Cmd("GETRANGE", []any{c.key, c.start, c.stop}...)}
}

// CmdSetRange prepares SETRANGE.
type CmdSetRange struct {
	conn   CmdConn
	key    string
	offset int64
	value  any
}

func (q CmdConn) SetRange(key string, offset int64, value any) CmdSetRange {
	return CmdSetRange{conn: q, key: key, offset: offset, value: value}
}

func (c CmdSetRange) Exec() OneRes {
	return OneRes{base: c.conn.Cmd("SETRANGE", []any{c.key, c.offset, c.value}...)}
}
