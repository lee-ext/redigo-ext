package redix

import (
	"slices"
)

// Hashes.

// CmdHSet prepares HSET.
type CmdHSet struct {
	conn   CmdConn
	key    string
	fields []any
}

func (q CmdConn) HSet(key string, fields ...any) CmdHSet {
	return CmdHSet{conn: q, key: key, fields: slices.Clone(fields)}
}

func (c CmdHSet) Exec() OneRes {
	return OneRes{base: c.conn.Cmd("HSET", cmdArgs([]any{c.key}, c.fields)...)}
}

// CmdHSetNX prepares HSETNX.
type CmdHSetNX struct {
	conn  CmdConn
	key   string
	field string
	value any
}

func (q CmdConn) HSetNX(key, field string, value any) CmdHSetNX {
	return CmdHSetNX{conn: q, key: key, field: field, value: value}
}

func (c CmdHSetNX) Exec() OneRes {
	return OneRes{base: c.conn.Cmd("HSETNX", []any{c.key, c.field, c.value}...)}
}

// CmdHGet prepares HGET.
type CmdHGet struct {
	conn  CmdConn
	key   string
	field string
}

func (q CmdConn) HGet(key, field string) CmdHGet {
	return CmdHGet{conn: q, key: key, field: field}
}

func (c CmdHGet) Exec() OneRes {
	return OneRes{base: c.conn.Cmd("HGET", []any{c.key, c.field}...)}
}

// CmdHMGet prepares HMGET.
type CmdHMGet struct {
	conn   CmdConn
	key    string
	fields []string
}

func (q CmdConn) HMGet(key string, fields ...string) CmdHMGet {
	return CmdHMGet{conn: q, key: key, fields: slices.Clone(fields)}
}

func (c CmdHMGet) Exec() MGetRes {
	return MGetRes{base: c.conn.Cmd("HMGET", cmdArgs([]any{c.key}, c.fields)...)}
}

// CmdHGetAll prepares HGETALL.
type CmdHGetAll struct {
	conn CmdConn
	key  string
}

func (q CmdConn) HGetAll(key string) CmdHGetAll {
	return CmdHGetAll{conn: q, key: key}
}

func (c CmdHGetAll) Exec() MapRes {
	return MapRes{base: c.conn.Cmd("HGETALL", []any{c.key}...)}
}

// CmdHDel prepares HDEL.
type CmdHDel struct {
	conn   CmdConn
	key    string
	fields []string
}

func (q CmdConn) HDel(key string, fields ...string) CmdHDel {
	return CmdHDel{conn: q, key: key, fields: slices.Clone(fields)}
}

func (c CmdHDel) Exec() OneRes {
	return OneRes{base: c.conn.Cmd("HDEL", cmdArgs([]any{c.key}, c.fields)...)}
}

// CmdHExists prepares HEXISTS.
type CmdHExists struct {
	conn  CmdConn
	key   string
	field string
}

func (q CmdConn) HExists(key, field string) CmdHExists {
	return CmdHExists{conn: q, key: key, field: field}
}

func (c CmdHExists) Exec() OneRes {
	return OneRes{base: c.conn.Cmd("HEXISTS", []any{c.key, c.field}...)}
}

// CmdHLen prepares HLEN.
type CmdHLen struct {
	conn CmdConn
	key  string
}

func (q CmdConn) HLen(key string) CmdHLen {
	return CmdHLen{conn: q, key: key}
}

func (c CmdHLen) Exec() OneRes {
	return OneRes{base: c.conn.Cmd("HLEN", []any{c.key}...)}
}

// CmdHKeys prepares HKEYS.
type CmdHKeys struct {
	conn CmdConn
	key  string
}

func (q CmdConn) HKeys(key string) CmdHKeys {
	return CmdHKeys{conn: q, key: key}
}

func (c CmdHKeys) Exec() MGetRes {
	return MGetRes{base: c.conn.Cmd("HKEYS", []any{c.key}...)}
}

// CmdHVals prepares HVALS.
type CmdHVals struct {
	conn CmdConn
	key  string
}

func (q CmdConn) HVals(key string) CmdHVals {
	return CmdHVals{conn: q, key: key}
}

func (c CmdHVals) Exec() MGetRes {
	return MGetRes{base: c.conn.Cmd("HVALS", []any{c.key}...)}
}

// CmdHIncrBy prepares HINCRBY.
type CmdHIncrBy struct {
	conn   CmdConn
	key    string
	field  string
	amount int64
}

func (q CmdConn) HIncrBy(key, field string, amount int64) CmdHIncrBy {
	return CmdHIncrBy{conn: q, key: key, field: field, amount: amount}
}

func (c CmdHIncrBy) Exec() OneRes {
	return OneRes{base: c.conn.Cmd("HINCRBY", []any{c.key, c.field, c.amount}...)}
}

// CmdHIncrByFloat prepares HINCRBYFLOAT.
type CmdHIncrByFloat struct {
	conn   CmdConn
	key    string
	field  string
	amount float64
}

func (q CmdConn) HIncrByFloat(key, field string, amount float64) CmdHIncrByFloat {
	return CmdHIncrByFloat{conn: q, key: key, field: field, amount: amount}
}

func (c CmdHIncrByFloat) Exec() OneRes {
	return OneRes{base: c.conn.Cmd("HINCRBYFLOAT", []any{c.key, c.field, c.amount}...)}
}

// CmdHScan prepares HSCAN.
type CmdHScan struct {
	conn    CmdConn
	key     string
	cursor  uint64
	options []any
}

func (q CmdConn) HScan(key string, cursor uint64, options ...any) CmdHScan {
	return CmdHScan{conn: q, key: key, cursor: cursor, options: slices.Clone(options)}
}

func (c CmdHScan) Exec() ScanRes {
	return ScanRes{base: c.conn.Cmd("HSCAN", cmdArgs([]any{c.key, c.cursor}, c.options)...)}
}

// CmdHExpire sets an expiration for one or more hash fields.
type CmdHExpire struct {
	conn      CmdConn
	command   string
	key       string
	expiry    int64
	fields    []string
	condition string
}

// HExpire sets the field TTL in seconds.
func (q CmdConn) HExpire(key string, seconds int64, fields ...string) CmdHExpire {
	return CmdHExpire{conn: q, command: "HEXPIRE", key: key, expiry: seconds, fields: slices.Clone(fields)}
}

// HPExpire sets the field TTL in milliseconds.
func (q CmdConn) HPExpire(key string, milliseconds int64, fields ...string) CmdHExpire {
	return CmdHExpire{conn: q, command: "HPEXPIRE", key: key, expiry: milliseconds, fields: slices.Clone(fields)}
}

// HExpireAt sets the field expiration to a Unix timestamp in seconds.
func (q CmdConn) HExpireAt(key string, seconds int64, fields ...string) CmdHExpire {
	return CmdHExpire{conn: q, command: "HEXPIREAT", key: key, expiry: seconds, fields: slices.Clone(fields)}
}

// HPExpireAt sets the field expiration to a Unix timestamp in milliseconds.
func (q CmdConn) HPExpireAt(key string, milliseconds int64, fields ...string) CmdHExpire {
	return CmdHExpire{conn: q, command: "HPEXPIREAT", key: key, expiry: milliseconds, fields: slices.Clone(fields)}
}

// NX sets expiration only for fields that have no existing TTL.
func (c CmdHExpire) NX() CmdHExpire {
	c.condition = "NX"
	return c
}

// XX sets expiration only for fields that already have a TTL.
func (c CmdHExpire) XX() CmdHExpire {
	c.condition = "XX"
	return c
}

// GT sets expiration only when the new TTL is greater.
func (c CmdHExpire) GT() CmdHExpire {
	c.condition = "GT"
	return c
}

// LT sets expiration only when the new TTL is shorter.
func (c CmdHExpire) LT() CmdHExpire {
	c.condition = "LT"
	return c
}

// Exec returns one integer status per requested field when the hash exists.
func (c CmdHExpire) Exec() MGetRes {
	args := make([]any, 0, len(c.fields)+5)
	args = append(args, c.key, c.expiry)
	if c.condition != "" {
		args = append(args, c.condition)
	}
	args = append(args, "FIELDS", len(c.fields))
	for _, field := range c.fields {
		args = append(args, field)
	}
	return MGetRes{base: c.conn.Cmd(c.command, args...)}
}

// CmdHashFieldTTL queries or clears expiration for one or more hash fields.
type CmdHashFieldTTL struct {
	conn    CmdConn
	command string
	key     string
	fields  []string
}

// HTTL returns the remaining field TTL in seconds.
func (q CmdConn) HTTL(key string, fields ...string) CmdHashFieldTTL {
	return CmdHashFieldTTL{conn: q, command: "HTTL", key: key, fields: slices.Clone(fields)}
}

// HPTTL returns the remaining field TTL in milliseconds.
func (q CmdConn) HPTTL(key string, fields ...string) CmdHashFieldTTL {
	return CmdHashFieldTTL{conn: q, command: "HPTTL", key: key, fields: slices.Clone(fields)}
}

// HExpireTime returns the field expiration timestamp in seconds.
func (q CmdConn) HExpireTime(key string, fields ...string) CmdHashFieldTTL {
	return CmdHashFieldTTL{conn: q, command: "HEXPIRETIME", key: key, fields: slices.Clone(fields)}
}

// HPExpireTime returns the field expiration timestamp in milliseconds.
func (q CmdConn) HPExpireTime(key string, fields ...string) CmdHashFieldTTL {
	return CmdHashFieldTTL{conn: q, command: "HPEXPIRETIME", key: key, fields: slices.Clone(fields)}
}

// HPersist removes the expiration from the specified hash fields.
func (q CmdConn) HPersist(key string, fields ...string) CmdHashFieldTTL {
	return CmdHashFieldTTL{conn: q, command: "HPERSIST", key: key, fields: slices.Clone(fields)}
}

func (c CmdHashFieldTTL) Exec() MGetRes {
	args := cmdArgs([]any{c.key, "FIELDS", len(c.fields)}, c.fields)
	return MGetRes{base: c.conn.Cmd(c.command, args...)}
}

// CmdHGetEx reads hash fields and optionally updates or clears their expiration.
type CmdHGetEx struct {
	conn   CmdConn
	key    string
	fields []string
	expiry string
	ttl    int64
}

func (q CmdConn) HGetEx(key string, fields ...string) CmdHGetEx {
	return CmdHGetEx{conn: q, key: key, fields: slices.Clone(fields)}
}

func (c CmdHGetEx) EX(seconds int64) CmdHGetEx { return c.withExpiry("EX", seconds) }

func (c CmdHGetEx) PX(milliseconds int64) CmdHGetEx { return c.withExpiry("PX", milliseconds) }

func (c CmdHGetEx) EXAT(seconds int64) CmdHGetEx { return c.withExpiry("EXAT", seconds) }

func (c CmdHGetEx) PXAT(milliseconds int64) CmdHGetEx { return c.withExpiry("PXAT", milliseconds) }

// Persist clears the field TTLs when reading them.
func (c CmdHGetEx) Persist() CmdHGetEx { return c.withExpiry("PERSIST", 0) }

func (c CmdHGetEx) withExpiry(expiry string, ttl int64) CmdHGetEx {
	c.expiry, c.ttl = expiry, ttl
	return c
}

func (c CmdHGetEx) Exec() MGetRes {
	args := make([]any, 0, len(c.fields)+5)
	args = append(args, c.key)
	if c.expiry != "" {
		args = append(args, c.expiry)
		if c.expiry != "PERSIST" {
			args = append(args, c.ttl)
		}
	}
	args = append(args, "FIELDS", len(c.fields))
	for _, field := range c.fields {
		args = append(args, field)
	}
	return MGetRes{base: c.conn.Cmd("HGETEX", args...)}
}

// CmdHSetEx writes hash fields with optional expiration and field conditions.
type CmdHSetEx struct {
	conn      CmdConn
	key       string
	pairs     []any
	condition string
	expiry    string
	ttl       int64
}

// HSetEx accepts alternating field names and values.
func (q CmdConn) HSetEx(key string, pairs ...any) CmdHSetEx {
	return CmdHSetEx{conn: q, key: key, pairs: slices.Clone(pairs)}
}

// FNX writes the fields only if none of them exist.
func (c CmdHSetEx) FNX() CmdHSetEx {
	c.condition = "FNX"
	return c
}

// FXX writes the fields only if all of them exist.
func (c CmdHSetEx) FXX() CmdHSetEx {
	c.condition = "FXX"
	return c
}

func (c CmdHSetEx) EX(seconds int64) CmdHSetEx { return c.withExpiry("EX", seconds) }

func (c CmdHSetEx) PX(milliseconds int64) CmdHSetEx { return c.withExpiry("PX", milliseconds) }

func (c CmdHSetEx) EXAT(seconds int64) CmdHSetEx { return c.withExpiry("EXAT", seconds) }

func (c CmdHSetEx) PXAT(milliseconds int64) CmdHSetEx { return c.withExpiry("PXAT", milliseconds) }

// KeepTTL preserves the fields' existing expiration times.
func (c CmdHSetEx) KeepTTL() CmdHSetEx { return c.withExpiry("KEEPTTL", 0) }

func (c CmdHSetEx) withExpiry(expiry string, ttl int64) CmdHSetEx {
	c.expiry, c.ttl = expiry, ttl
	return c
}

// Exec returns 1 when the fields were written and 0 when the condition failed.
func (c CmdHSetEx) Exec() OneRes {
	args := make([]any, 0, len(c.pairs)+6)
	args = append(args, c.key)
	if c.condition != "" {
		args = append(args, c.condition)
	}
	if c.expiry != "" {
		args = append(args, c.expiry)
		if c.expiry != "KEEPTTL" {
			args = append(args, c.ttl)
		}
	}
	args = append(args, "FIELDS", len(c.pairs)/2)
	args = append(args, c.pairs...)
	return OneRes{base: c.conn.Cmd("HSETEX", args...)}
}
