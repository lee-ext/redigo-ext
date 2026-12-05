package redix

import (
	"slices"
)

// Sets.

// CmdSAdd prepares SADD.
type CmdSAdd struct {
	conn    CmdConn
	key     string
	members []any
}

func (q CmdConn) SAdd(key string, members ...any) CmdSAdd {
	return CmdSAdd{conn: q, key: key, members: slices.Clone(members)}
}

func (c CmdSAdd) Exec() OneRes {
	return OneRes{base: c.conn.Cmd("SADD", cmdArgs([]any{c.key}, c.members)...)}
}

// CmdSRem prepares SREM.
type CmdSRem struct {
	conn    CmdConn
	key     string
	members []any
}

func (q CmdConn) SRem(key string, members ...any) CmdSRem {
	return CmdSRem{conn: q, key: key, members: slices.Clone(members)}
}

func (c CmdSRem) Exec() OneRes {
	return OneRes{base: c.conn.Cmd("SREM", cmdArgs([]any{c.key}, c.members)...)}
}

// CmdSIsMember prepares SISMEMBER.
type CmdSIsMember struct {
	conn   CmdConn
	key    string
	member any
}

func (q CmdConn) SIsMember(key string, member any) CmdSIsMember {
	return CmdSIsMember{conn: q, key: key, member: member}
}

func (c CmdSIsMember) Exec() OneRes {
	return OneRes{base: c.conn.Cmd("SISMEMBER", []any{c.key, c.member}...)}
}

// CmdSMIsMember prepares SMISMEMBER.
type CmdSMIsMember struct {
	conn    CmdConn
	key     string
	members []any
}

func (q CmdConn) SMIsMember(key string, members ...any) CmdSMIsMember {
	return CmdSMIsMember{conn: q, key: key, members: slices.Clone(members)}
}

func (c CmdSMIsMember) Exec() MGetRes {
	return MGetRes{base: c.conn.Cmd("SMISMEMBER", cmdArgs([]any{c.key}, c.members)...)}
}

// CmdSMembers prepares SMEMBERS.
type CmdSMembers struct {
	conn CmdConn
	key  string
}

func (q CmdConn) SMembers(key string) CmdSMembers {
	return CmdSMembers{conn: q, key: key}
}

func (c CmdSMembers) Exec() MGetRes {
	return MGetRes{base: c.conn.Cmd("SMEMBERS", []any{c.key}...)}
}

// CmdSCard prepares SCARD.
type CmdSCard struct {
	conn CmdConn
	key  string
}

func (q CmdConn) SCard(key string) CmdSCard {
	return CmdSCard{conn: q, key: key}
}

func (c CmdSCard) Exec() OneRes {
	return OneRes{base: c.conn.Cmd("SCARD", []any{c.key}...)}
}

// CmdSPop prepares SPOP.
type CmdSPop struct {
	conn  CmdConn
	key   string
	count []int64
}

func (q CmdConn) SPop(key string, count ...int64) CmdSPop {
	return CmdSPop{conn: q, key: key, count: slices.Clone(count)}
}

func (c CmdSPop) Exec() MGetRes {
	return MGetRes{base: c.conn.Cmd("SPOP", cmdArgs([]any{c.key}, c.count)...)}
}

// CmdSRandMember prepares SRANDMEMBER.
type CmdSRandMember struct {
	conn  CmdConn
	key   string
	count []int64
}

func (q CmdConn) SRandMember(key string, count ...int64) CmdSRandMember {
	return CmdSRandMember{conn: q, key: key, count: slices.Clone(count)}
}

func (c CmdSRandMember) Exec() MGetRes {
	return MGetRes{base: c.conn.Cmd("SRANDMEMBER", cmdArgs([]any{c.key}, c.count)...)}
}

// CmdSMove prepares SMOVE.
type CmdSMove struct {
	conn        CmdConn
	source      string
	destination string
	member      any
}

func (q CmdConn) SMove(source, destination string, member any) CmdSMove {
	return CmdSMove{conn: q, source: source, destination: destination, member: member}
}

func (c CmdSMove) Exec() OneRes {
	return OneRes{base: c.conn.Cmd("SMOVE", []any{c.source, c.destination, c.member}...)}
}

// CmdSDiff prepares SDIFF.
type CmdSDiff struct {
	conn CmdConn
	keys []string
}

func (q CmdConn) SDiff(keys ...string) CmdSDiff {
	return CmdSDiff{conn: q, keys: slices.Clone(keys)}
}

func (c CmdSDiff) Exec() MGetRes {
	return MGetRes{base: c.conn.Cmd("SDIFF", cmdArgs(nil, c.keys)...)}
}

// CmdSInter prepares SINTER.
type CmdSInter struct {
	conn CmdConn
	keys []string
}

func (q CmdConn) SInter(keys ...string) CmdSInter {
	return CmdSInter{conn: q, keys: slices.Clone(keys)}
}

func (c CmdSInter) Exec() MGetRes {
	return MGetRes{base: c.conn.Cmd("SINTER", cmdArgs(nil, c.keys)...)}
}

// CmdSUnion prepares SUNION.
type CmdSUnion struct {
	conn CmdConn
	keys []string
}

func (q CmdConn) SUnion(keys ...string) CmdSUnion {
	return CmdSUnion{conn: q, keys: slices.Clone(keys)}
}

func (c CmdSUnion) Exec() MGetRes {
	return MGetRes{base: c.conn.Cmd("SUNION", cmdArgs(nil, c.keys)...)}
}

// CmdSScan prepares SSCAN.
type CmdSScan struct {
	conn    CmdConn
	key     string
	cursor  uint64
	options []any
}

func (q CmdConn) SScan(key string, cursor uint64, options ...any) CmdSScan {
	return CmdSScan{conn: q, key: key, cursor: cursor, options: slices.Clone(options)}
}

func (c CmdSScan) Exec() ScanRes {
	return ScanRes{base: c.conn.Cmd("SSCAN", cmdArgs([]any{c.key, c.cursor}, c.options)...)}
}
