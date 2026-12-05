package redix

import (
	"slices"
)

// StreamRowsRes decodes stream entries or per-stream batches.
type StreamRowsRes struct{ base BaseRes }

func (r StreamRowsRes) Get[T RedisType]() (T, bool, error) { return r.base.Get[T]() }

func (r StreamRowsRes) MGet[T RedisType]() ([]T, []bool, error) { return r.base.MGet[T]() }

func (r StreamRowsRes) MGetT2[R0, R1 RedisType]() ([]T2[T2[R0, R1], [2]bool], error) {
	return r.base.MGetT2[R0, R1]()
}

// GetMap decodes stream entries by ID or batches by stream name.
func (r StreamRowsRes) GetMap[K interface {
	comparable
	RedisType
}, V RedisType]() (map[K]V, error) {
	return r.base.GetMap[K, V]()
}

// PendingRes decodes the XPENDING summary or its per-message rows.
type PendingRes struct{ base BaseRes }

func (r PendingRes) Get[T RedisType]() (T, bool, error) { return r.base.Get[T]() }

func (r PendingRes) GetT4[R0, R1, R2, R3 RedisType]() (T4[R0, R1, R2, R3], [4]bool, error) {
	return r.base.GetT4[R0, R1, R2, R3]()
}

func (r PendingRes) MGetT4[R0, R1, R2, R3 RedisType]() ([]T2[T4[R0, R1, R2, R3], [4]bool], error) {
	return r.base.MGetT4[R0, R1, R2, R3]()
}

// AutoClaimRes decodes the XAUTOCLAIM cursor, entries, and optional deleted IDs.
type AutoClaimRes struct{ base BaseRes }

func (r AutoClaimRes) Get[T RedisType]() (T, bool, error) { return r.base.Get[T]() }

func (r AutoClaimRes) GetT2[R0, R1 RedisType]() (T2[R0, R1], [2]bool, error) {
	return r.base.GetT2[R0, R1]()
}

func (r AutoClaimRes) GetT3[R0, R1, R2 RedisType]() (T3[R0, R1, R2], [3]bool, error) {
	return r.base.GetT3[R0, R1, R2]()
}

// StreamInfoRes decodes stream metadata or a collection of metadata replies.
type StreamInfoRes struct{ base BaseRes }

func (r StreamInfoRes) Get[T RedisType]() (T, bool, error) { return r.base.Get[T]() }

func (r StreamInfoRes) MGet[T RedisType]() ([]T, []bool, error) { return r.base.MGet[T]() }

func (r StreamInfoRes) GetMap[K interface {
	comparable
	RedisType
}, V RedisType]() (map[K]V, error) {
	return (MapRes{base: r.base}).GetMap[K, V]()
}

// MGetT2 returns the fields in a metadata reply in reply order.
func (r StreamInfoRes) MGetT2[R0, R1 RedisType]() ([]T2[T2[R0, R1], [2]bool], error) {
	return (MapRes{base: r.base}).MGetT2[R0, R1]()
}

// Streams.

// CmdXAdd prepares XADD.
type CmdXAdd struct {
	conn   CmdConn
	key    string
	id     string
	fields []any
}

func (q CmdConn) XAdd(key, id string, fields ...any) CmdXAdd {
	return CmdXAdd{conn: q, key: key, id: id, fields: slices.Clone(fields)}
}

func (c CmdXAdd) Exec() OneRes {
	return OneRes{base: c.conn.Cmd("XADD", cmdArgs([]any{c.key, c.id}, c.fields)...)}
}

// CmdXLen prepares XLEN.
type CmdXLen struct {
	conn CmdConn
	key  string
}

func (q CmdConn) XLen(key string) CmdXLen {
	return CmdXLen{conn: q, key: key}
}

func (c CmdXLen) Exec() OneRes {
	return OneRes{base: c.conn.Cmd("XLEN", []any{c.key}...)}
}

// CmdXRange prepares XRANGE.
type CmdXRange struct {
	conn    CmdConn
	key     string
	start   string
	end     string
	options []any
}

func (q CmdConn) XRange(key, start, end string, options ...any) CmdXRange {
	return CmdXRange{conn: q, key: key, start: start, end: end, options: slices.Clone(options)}
}

func (c CmdXRange) Exec() StreamRowsRes {
	return StreamRowsRes{base: c.conn.Cmd("XRANGE", cmdArgs([]any{c.key, c.start, c.end}, c.options)...)}
}

// CmdXRevRange prepares XREVRANGE.
type CmdXRevRange struct {
	conn    CmdConn
	key     string
	end     string
	start   string
	options []any
}

func (q CmdConn) XRevRange(key, end, start string, options ...any) CmdXRevRange {
	return CmdXRevRange{conn: q, key: key, end: end, start: start, options: slices.Clone(options)}
}

func (c CmdXRevRange) Exec() StreamRowsRes {
	return StreamRowsRes{base: c.conn.Cmd("XREVRANGE", cmdArgs([]any{c.key, c.end, c.start}, c.options)...)}
}

// CmdXRead prepares XREAD.
type CmdXRead struct {
	conn CmdConn
	args []any
}

func (q CmdConn) XRead(args ...any) CmdXRead {
	return CmdXRead{conn: q, args: slices.Clone(args)}
}

func (c CmdXRead) Exec() StreamRowsRes {
	return StreamRowsRes{base: c.conn.Cmd("XREAD", cmdArgs(nil, c.args)...)}
}

// CmdXReadGroup prepares XREADGROUP.
type CmdXReadGroup struct {
	conn     CmdConn
	group    string
	consumer string
	args     []any
}

func (q CmdConn) XReadGroup(group, consumer string, args ...any) CmdXReadGroup {
	return CmdXReadGroup{conn: q, group: group, consumer: consumer, args: slices.Clone(args)}
}

func (c CmdXReadGroup) Exec() StreamRowsRes {
	return StreamRowsRes{base: c.conn.Cmd("XREADGROUP", cmdArgs([]any{"GROUP", c.group, c.consumer}, c.args)...)}
}

// CmdXAck prepares XACK.
type CmdXAck struct {
	conn  CmdConn
	key   string
	group string
	ids   []string
}

func (q CmdConn) XAck(key, group string, ids ...string) CmdXAck {
	return CmdXAck{conn: q, key: key, group: group, ids: slices.Clone(ids)}
}

func (c CmdXAck) Exec() OneRes {
	return OneRes{base: c.conn.Cmd("XACK", cmdArgs([]any{c.key, c.group}, c.ids)...)}
}

// CmdXDel prepares XDEL.
type CmdXDel struct {
	conn CmdConn
	key  string
	ids  []string
}

func (q CmdConn) XDel(key string, ids ...string) CmdXDel {
	return CmdXDel{conn: q, key: key, ids: slices.Clone(ids)}
}

func (c CmdXDel) Exec() OneRes {
	return OneRes{base: c.conn.Cmd("XDEL", cmdArgs([]any{c.key}, c.ids)...)}
}

// CmdXTrim prepares XTRIM.
type CmdXTrim struct {
	conn    CmdConn
	key     string
	options []any
}

func (q CmdConn) XTrim(key string, options ...any) CmdXTrim {
	return CmdXTrim{conn: q, key: key, options: slices.Clone(options)}
}

func (c CmdXTrim) Exec() OneRes {
	return OneRes{base: c.conn.Cmd("XTRIM", cmdArgs([]any{c.key}, c.options)...)}
}

// CmdXPending prepares XPENDING.
type CmdXPending struct {
	conn    CmdConn
	key     string
	group   string
	options []any
}

func (q CmdConn) XPending(key, group string, options ...any) CmdXPending {
	return CmdXPending{conn: q, key: key, group: group, options: slices.Clone(options)}
}

func (c CmdXPending) Exec() PendingRes {
	return PendingRes{base: c.conn.Cmd("XPENDING", cmdArgs([]any{c.key, c.group}, c.options)...)}
}

// CmdXClaim prepares XCLAIM.
type CmdXClaim struct {
	conn     CmdConn
	key      string
	group    string
	consumer string
	minIdle  int64
	args     []any
}

func (q CmdConn) XClaim(key, group, consumer string, minIdle int64, args ...any) CmdXClaim {
	return CmdXClaim{conn: q, key: key, group: group, consumer: consumer, minIdle: minIdle, args: slices.Clone(args)}
}

func (c CmdXClaim) Exec() StreamRowsRes {
	return StreamRowsRes{base: c.conn.Cmd("XCLAIM", cmdArgs([]any{c.key, c.group, c.consumer, c.minIdle}, c.args)...)}
}

// CmdXAutoClaim prepares XAUTOCLAIM.
type CmdXAutoClaim struct {
	conn     CmdConn
	key      string
	group    string
	consumer string
	minIdle  int64
	start    string
	options  []any
}

func (q CmdConn) XAutoClaim(key, group, consumer string, minIdle int64, start string, options ...any) CmdXAutoClaim {
	return CmdXAutoClaim{conn: q, key: key, group: group, consumer: consumer, minIdle: minIdle, start: start, options: slices.Clone(options)}
}

func (c CmdXAutoClaim) Exec() AutoClaimRes {
	return AutoClaimRes{base: c.conn.Cmd("XAUTOCLAIM", cmdArgs([]any{c.key, c.group, c.consumer, c.minIdle, c.start}, c.options)...)}
}

// CmdXGroup prepares XGROUP.
type CmdXGroup struct {
	conn       CmdConn
	subcommand string
	key        string
	args       []any
}

func (q CmdConn) XGroup(subcommand, key string, args ...any) CmdXGroup {
	return CmdXGroup{conn: q, subcommand: subcommand, key: key, args: slices.Clone(args)}
}

func (c CmdXGroup) Exec() MGetRes {
	return MGetRes{base: c.conn.Cmd("XGROUP", cmdArgs([]any{c.subcommand, c.key}, c.args)...)}
}

// CmdXInfo prepares XINFO.
type CmdXInfo struct {
	conn       CmdConn
	subcommand string
	key        string
	args       []any
}

func (q CmdConn) XInfo(subcommand, key string, args ...any) CmdXInfo {
	return CmdXInfo{conn: q, subcommand: subcommand, key: key, args: slices.Clone(args)}
}

func (c CmdXInfo) Exec() StreamInfoRes {
	return StreamInfoRes{base: c.conn.Cmd("XINFO", cmdArgs([]any{c.subcommand, c.key}, c.args)...)}
}
