package redix

import (
	"slices"
)

// Connection and keyspace.

// CmdPing prepares PING.
type CmdPing struct {
	conn    CmdConn
	message []string
}

func (q CmdConn) Ping(message ...string) CmdPing {
	return CmdPing{conn: q, message: slices.Clone(message)}
}

func (c CmdPing) Exec() OneRes {
	return OneRes{base: c.conn.Cmd("PING", cmdArgs(nil, c.message)...)}
}

// CmdEcho prepares ECHO.
type CmdEcho struct {
	conn    CmdConn
	message any
}

func (q CmdConn) Echo(message any) CmdEcho {
	return CmdEcho{conn: q, message: message}
}

func (c CmdEcho) Exec() OneRes {
	return OneRes{base: c.conn.Cmd("ECHO", []any{c.message}...)}
}

// CmdSelect prepares SELECT.
type CmdSelect struct {
	conn     CmdConn
	database int
}

func (q CmdConn) Select(database int) CmdSelect {
	return CmdSelect{conn: q, database: database}
}

func (c CmdSelect) Exec() OneRes {
	return OneRes{base: c.conn.Cmd("SELECT", []any{c.database}...)}
}

// CmdInfo prepares INFO.
type CmdInfo struct {
	conn     CmdConn
	sections []string
}

func (q CmdConn) Info(sections ...string) CmdInfo {
	return CmdInfo{conn: q, sections: slices.Clone(sections)}
}

func (c CmdInfo) Exec() OneRes {
	return OneRes{base: c.conn.Cmd("INFO", cmdArgs(nil, c.sections)...)}
}

// CmdDBSize prepares DBSIZE.
type CmdDBSize struct{ conn CmdConn }

func (q CmdConn) DBSize() CmdDBSize {
	return CmdDBSize{conn: q}
}

func (c CmdDBSize) Exec() OneRes {
	return OneRes{base: c.conn.Cmd("DBSIZE")}
}

// CmdDel prepares DEL.
type CmdDel struct {
	conn CmdConn
	keys []string
}

func (q CmdConn) Del(keys ...string) CmdDel {
	return CmdDel{conn: q, keys: slices.Clone(keys)}
}

func (c CmdDel) Exec() OneRes {
	return OneRes{base: c.conn.Cmd("DEL", cmdArgs(nil, c.keys)...)}
}

// CmdUnlink prepares UNLINK.
type CmdUnlink struct {
	conn CmdConn
	keys []string
}

func (q CmdConn) Unlink(keys ...string) CmdUnlink {
	return CmdUnlink{conn: q, keys: slices.Clone(keys)}
}

func (c CmdUnlink) Exec() OneRes {
	return OneRes{base: c.conn.Cmd("UNLINK", cmdArgs(nil, c.keys)...)}
}

// CmdExists prepares EXISTS.
type CmdExists struct {
	conn CmdConn
	keys []string
}

func (q CmdConn) Exists(keys ...string) CmdExists {
	return CmdExists{conn: q, keys: slices.Clone(keys)}
}

func (c CmdExists) Exec() OneRes {
	return OneRes{base: c.conn.Cmd("EXISTS", cmdArgs(nil, c.keys)...)}
}

// CmdTouch prepares TOUCH.
type CmdTouch struct {
	conn CmdConn
	keys []string
}

func (q CmdConn) Touch(keys ...string) CmdTouch {
	return CmdTouch{conn: q, keys: slices.Clone(keys)}
}

func (c CmdTouch) Exec() OneRes {
	return OneRes{base: c.conn.Cmd("TOUCH", cmdArgs(nil, c.keys)...)}
}

// CmdType prepares TYPE.
type CmdType struct {
	conn CmdConn
	key  string
}

func (q CmdConn) Type(key string) CmdType {
	return CmdType{conn: q, key: key}
}

func (c CmdType) Exec() OneRes {
	return OneRes{base: c.conn.Cmd("TYPE", []any{c.key}...)}
}

// CmdExpire prepares EXPIRE.
type CmdExpire struct {
	conn    CmdConn
	key     string
	seconds int64
}

func (q CmdConn) Expire(key string, seconds int64) CmdExpire {
	return CmdExpire{conn: q, key: key, seconds: seconds}
}

func (c CmdExpire) Exec() OneRes {
	return OneRes{base: c.conn.Cmd("EXPIRE", []any{c.key, c.seconds}...)}
}

// CmdPExpire prepares PEXPIRE.
type CmdPExpire struct {
	conn         CmdConn
	key          string
	milliseconds int64
}

func (q CmdConn) PExpire(key string, milliseconds int64) CmdPExpire {
	return CmdPExpire{conn: q, key: key, milliseconds: milliseconds}
}

func (c CmdPExpire) Exec() OneRes {
	return OneRes{base: c.conn.Cmd("PEXPIRE", []any{c.key, c.milliseconds}...)}
}

// CmdExpireAt prepares EXPIREAT.
type CmdExpireAt struct {
	conn        CmdConn
	key         string
	unixSeconds int64
}

func (q CmdConn) ExpireAt(key string, unixSeconds int64) CmdExpireAt {
	return CmdExpireAt{conn: q, key: key, unixSeconds: unixSeconds}
}

func (c CmdExpireAt) Exec() OneRes {
	return OneRes{base: c.conn.Cmd("EXPIREAT", []any{c.key, c.unixSeconds}...)}
}

// CmdPExpireAt prepares PEXPIREAT.
type CmdPExpireAt struct {
	conn             CmdConn
	key              string
	unixMilliseconds int64
}

func (q CmdConn) PExpireAt(key string, unixMilliseconds int64) CmdPExpireAt {
	return CmdPExpireAt{conn: q, key: key, unixMilliseconds: unixMilliseconds}
}

func (c CmdPExpireAt) Exec() OneRes {
	return OneRes{base: c.conn.Cmd("PEXPIREAT", []any{c.key, c.unixMilliseconds}...)}
}

// CmdTTL prepares TTL.
type CmdTTL struct {
	conn CmdConn
	key  string
}

func (q CmdConn) TTL(key string) CmdTTL {
	return CmdTTL{conn: q, key: key}
}

func (c CmdTTL) Exec() OneRes {
	return OneRes{base: c.conn.Cmd("TTL", []any{c.key}...)}
}

// CmdPTTL prepares PTTL.
type CmdPTTL struct {
	conn CmdConn
	key  string
}

func (q CmdConn) PTTL(key string) CmdPTTL {
	return CmdPTTL{conn: q, key: key}
}

func (c CmdPTTL) Exec() OneRes {
	return OneRes{base: c.conn.Cmd("PTTL", []any{c.key}...)}
}

// CmdPersist prepares PERSIST.
type CmdPersist struct {
	conn CmdConn
	key  string
}

func (q CmdConn) Persist(key string) CmdPersist {
	return CmdPersist{conn: q, key: key}
}

func (c CmdPersist) Exec() OneRes {
	return OneRes{base: c.conn.Cmd("PERSIST", []any{c.key}...)}
}

// CmdRename prepares RENAME.
type CmdRename struct {
	conn   CmdConn
	key    string
	newKey string
}

func (q CmdConn) Rename(key, newKey string) CmdRename {
	return CmdRename{conn: q, key: key, newKey: newKey}
}

func (c CmdRename) Exec() OneRes {
	return OneRes{base: c.conn.Cmd("RENAME", []any{c.key, c.newKey}...)}
}

// CmdRenameNX prepares RENAMENX.
type CmdRenameNX struct {
	conn   CmdConn
	key    string
	newKey string
}

func (q CmdConn) RenameNX(key, newKey string) CmdRenameNX {
	return CmdRenameNX{conn: q, key: key, newKey: newKey}
}

func (c CmdRenameNX) Exec() OneRes {
	return OneRes{base: c.conn.Cmd("RENAMENX", []any{c.key, c.newKey}...)}
}

// CmdScan prepares SCAN.
type CmdScan struct {
	conn    CmdConn
	cursor  uint64
	options []any
}

func (q CmdConn) Scan(cursor uint64, options ...any) CmdScan {
	return CmdScan{conn: q, cursor: cursor, options: slices.Clone(options)}
}

func (c CmdScan) Exec() ScanRes {
	return ScanRes{base: c.conn.Cmd("SCAN", cmdArgs([]any{c.cursor}, c.options)...)}
}
