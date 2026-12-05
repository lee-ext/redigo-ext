package redix

import (
	"slices"
)

// cmdArgs combines fixed and variadic arguments in a new slice.
func cmdArgs[T any](prefix []any, tail []T) []any {
	args := make([]any, len(prefix)+len(tail))
	copy(args, prefix)
	for i, arg := range tail {
		args[len(prefix)+i] = arg
	}
	return args
}

// ExecRes decodes a scalar command reply.
type ExecRes struct{ base BaseRes }

func (r ExecRes) Get[T RedisType]() (T, bool, error) { return r.base.Get[T]() }

// MGetRes decodes a collection of values or a scalar reply when supported.
type MGetRes struct{ base BaseRes }

func (r MGetRes) Get[T RedisType]() (T, bool, error) { return r.base.Get[T]() }

func (r MGetRes) MGet[T RedisType]() ([]T, []bool, error) { return r.base.MGet[T]() }

// MapRes decodes key-value replies in either RESP version.
type MapRes struct{ base BaseRes }

func (r MapRes) Get[T RedisType]() (T, bool, error) { return r.base.Get[T]() }

func (r MapRes) GetMap[K interface {
	comparable
	RedisType
}, V RedisType]() (map[K]V, error) {
	if r.base.data.Kind() == KindMap {
		return r.base.GetMap[K, V]()
	}
	return r.base.GetMapFlat[K, V]()
}

// MGetT2 returns each key-value pair and its presence flags in reply order.
func (r MapRes) MGetT2[R0, R1 RedisType]() ([]T2[T2[R0, R1], [2]bool], error) {
	if r.base.data.Kind() == KindMap {
		return r.base.MGetT2[R0, R1]()
	}
	return r.base.MGetT2Flat[R0, R1]()
}

// ScanRes decodes a cursor and a collection. Use Value for the collection.
type ScanRes struct{ base BaseRes }

func (r ScanRes) Get[T RedisType]() (T, bool, error) { return r.base.Get[T]() }

func (r ScanRes) GetT2[R0, R1 RedisType]() (T2[R0, R1], [2]bool, error) {
	return r.base.GetT2[R0, R1]()
}

// ScoredRes decodes sorted-set members or member-score pairs.
type ScoredRes struct{ base BaseRes }

func (r ScoredRes) Get[T RedisType]() (T, bool, error) { return r.base.Get[T]() }

func (r ScoredRes) MGet[T RedisType]() ([]T, []bool, error) { return r.base.MGet[T]() }

func (r ScoredRes) MGetT2[R0, R1 RedisType]() ([]T2[T2[R0, R1], [2]bool], error) {
	if r.nestedPairs() {
		return r.base.MGetT2[R0, R1]()
	}
	return r.base.MGetT2Flat[R0, R1]()
}

func (r ScoredRes) MGetT2Flat[R0, R1 RedisType]() ([]T2[T2[R0, R1], [2]bool], error) {
	return r.base.MGetT2Flat[R0, R1]()
}

// GetMap decodes a member-score reply. Use WithScores when building a ZRange.
func (r ScoredRes) GetMap[K interface {
	comparable
	RedisType
}, V RedisType]() (map[K]V, error) {
	if r.nestedPairs() {
		return r.base.GetMap[K, V]()
	}
	return r.base.GetMapFlat[K, V]()
}

func (r ScoredRes) nestedPairs() bool {
	items, _, ok := r.base.data.aggregate(r.base.data.Kind())
	return ok && len(items) > 0 && items[0] == byte(KindArray)
}

// GeoSearchRes decodes member names and optional distance, hash, and coordinates.
type GeoSearchRes struct{ base BaseRes }

func (r GeoSearchRes) Get[T RedisType]() (T, bool, error) { return r.base.Get[T]() }

func (r GeoSearchRes) MGet[T RedisType]() ([]T, []bool, error) { return r.base.MGet[T]() }

func (r GeoSearchRes) MGetT2[R0, R1 RedisType]() ([]T2[T2[R0, R1], [2]bool], error) {
	return r.base.MGetT2[R0, R1]()
}

// GetMap decodes member-value pairs produced by one WITH option.
func (r GeoSearchRes) GetMap[K interface {
	comparable
	RedisType
}, V RedisType]() (map[K]V, error) {
	return r.base.GetMap[K, V]()
}

func (r GeoSearchRes) MGetT3[R0, R1, R2 RedisType]() ([]T2[T3[R0, R1, R2], [3]bool], error) {
	return r.base.MGetT3[R0, R1, R2]()
}

func (r GeoSearchRes) MGetT4[R0, R1, R2, R3 RedisType]() ([]T2[T4[R0, R1, R2, R3], [4]bool], error) {
	return r.base.MGetT4[R0, R1, R2, R3]()
}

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
func (s CmdSet) Exec() ExecRes {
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
	return ExecRes{base: s.conn.Cmd("SET", args...)}
}

// Connection and keyspace.

// CmdPing prepares PING.
type CmdPing struct {
	conn    CmdConn
	message []string
}

func (q CmdConn) Ping(message ...string) CmdPing {
	return CmdPing{conn: q, message: slices.Clone(message)}
}

func (c CmdPing) Exec() ExecRes {
	return ExecRes{base: c.conn.Cmd("PING", cmdArgs(nil, c.message)...)}
}

// CmdEcho prepares ECHO.
type CmdEcho struct {
	conn    CmdConn
	message any
}

func (q CmdConn) Echo(message any) CmdEcho {
	return CmdEcho{conn: q, message: message}
}

func (c CmdEcho) Exec() ExecRes {
	return ExecRes{base: c.conn.Cmd("ECHO", []any{c.message}...)}
}

// CmdSelect prepares SELECT.
type CmdSelect struct {
	conn     CmdConn
	database int
}

func (q CmdConn) Select(database int) CmdSelect {
	return CmdSelect{conn: q, database: database}
}

func (c CmdSelect) Exec() ExecRes {
	return ExecRes{base: c.conn.Cmd("SELECT", []any{c.database}...)}
}

// CmdInfo prepares INFO.
type CmdInfo struct {
	conn     CmdConn
	sections []string
}

func (q CmdConn) Info(sections ...string) CmdInfo {
	return CmdInfo{conn: q, sections: slices.Clone(sections)}
}

func (c CmdInfo) Exec() ExecRes {
	return ExecRes{base: c.conn.Cmd("INFO", cmdArgs(nil, c.sections)...)}
}

// CmdDBSize prepares DBSIZE.
type CmdDBSize struct{ conn CmdConn }

func (q CmdConn) DBSize() CmdDBSize {
	return CmdDBSize{conn: q}
}

func (c CmdDBSize) Exec() ExecRes {
	return ExecRes{base: c.conn.Cmd("DBSIZE")}
}

// CmdDel prepares DEL.
type CmdDel struct {
	conn CmdConn
	keys []string
}

func (q CmdConn) Del(keys ...string) CmdDel {
	return CmdDel{conn: q, keys: slices.Clone(keys)}
}

func (c CmdDel) Exec() ExecRes {
	return ExecRes{base: c.conn.Cmd("DEL", cmdArgs(nil, c.keys)...)}
}

// CmdUnlink prepares UNLINK.
type CmdUnlink struct {
	conn CmdConn
	keys []string
}

func (q CmdConn) Unlink(keys ...string) CmdUnlink {
	return CmdUnlink{conn: q, keys: slices.Clone(keys)}
}

func (c CmdUnlink) Exec() ExecRes {
	return ExecRes{base: c.conn.Cmd("UNLINK", cmdArgs(nil, c.keys)...)}
}

// CmdExists prepares EXISTS.
type CmdExists struct {
	conn CmdConn
	keys []string
}

func (q CmdConn) Exists(keys ...string) CmdExists {
	return CmdExists{conn: q, keys: slices.Clone(keys)}
}

func (c CmdExists) Exec() ExecRes {
	return ExecRes{base: c.conn.Cmd("EXISTS", cmdArgs(nil, c.keys)...)}
}

// CmdTouch prepares TOUCH.
type CmdTouch struct {
	conn CmdConn
	keys []string
}

func (q CmdConn) Touch(keys ...string) CmdTouch {
	return CmdTouch{conn: q, keys: slices.Clone(keys)}
}

func (c CmdTouch) Exec() ExecRes {
	return ExecRes{base: c.conn.Cmd("TOUCH", cmdArgs(nil, c.keys)...)}
}

// CmdType prepares TYPE.
type CmdType struct {
	conn CmdConn
	key  string
}

func (q CmdConn) Type(key string) CmdType {
	return CmdType{conn: q, key: key}
}

func (c CmdType) Exec() ExecRes {
	return ExecRes{base: c.conn.Cmd("TYPE", []any{c.key}...)}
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

func (c CmdExpire) Exec() ExecRes {
	return ExecRes{base: c.conn.Cmd("EXPIRE", []any{c.key, c.seconds}...)}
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

func (c CmdPExpire) Exec() ExecRes {
	return ExecRes{base: c.conn.Cmd("PEXPIRE", []any{c.key, c.milliseconds}...)}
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

func (c CmdExpireAt) Exec() ExecRes {
	return ExecRes{base: c.conn.Cmd("EXPIREAT", []any{c.key, c.unixSeconds}...)}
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

func (c CmdPExpireAt) Exec() ExecRes {
	return ExecRes{base: c.conn.Cmd("PEXPIREAT", []any{c.key, c.unixMilliseconds}...)}
}

// CmdTTL prepares TTL.
type CmdTTL struct {
	conn CmdConn
	key  string
}

func (q CmdConn) TTL(key string) CmdTTL {
	return CmdTTL{conn: q, key: key}
}

func (c CmdTTL) Exec() ExecRes {
	return ExecRes{base: c.conn.Cmd("TTL", []any{c.key}...)}
}

// CmdPTTL prepares PTTL.
type CmdPTTL struct {
	conn CmdConn
	key  string
}

func (q CmdConn) PTTL(key string) CmdPTTL {
	return CmdPTTL{conn: q, key: key}
}

func (c CmdPTTL) Exec() ExecRes {
	return ExecRes{base: c.conn.Cmd("PTTL", []any{c.key}...)}
}

// CmdPersist prepares PERSIST.
type CmdPersist struct {
	conn CmdConn
	key  string
}

func (q CmdConn) Persist(key string) CmdPersist {
	return CmdPersist{conn: q, key: key}
}

func (c CmdPersist) Exec() ExecRes {
	return ExecRes{base: c.conn.Cmd("PERSIST", []any{c.key}...)}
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

func (c CmdRename) Exec() ExecRes {
	return ExecRes{base: c.conn.Cmd("RENAME", []any{c.key, c.newKey}...)}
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

func (c CmdRenameNX) Exec() ExecRes {
	return ExecRes{base: c.conn.Cmd("RENAMENX", []any{c.key, c.newKey}...)}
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

// Strings.

// CmdGet prepares GET.
type CmdGet struct {
	conn CmdConn
	key  string
}

func (q CmdConn) Get(key string) CmdGet {
	return CmdGet{conn: q, key: key}
}

func (c CmdGet) Exec() ExecRes {
	return ExecRes{base: c.conn.Cmd("GET", []any{c.key}...)}
}

// CmdGetDel prepares GETDEL.
type CmdGetDel struct {
	conn CmdConn
	key  string
}

func (q CmdConn) GetDel(key string) CmdGetDel {
	return CmdGetDel{conn: q, key: key}
}

func (c CmdGetDel) Exec() ExecRes {
	return ExecRes{base: c.conn.Cmd("GETDEL", []any{c.key}...)}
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

func (c CmdGetEx) Exec() ExecRes {
	return ExecRes{base: c.conn.Cmd("GETEX", cmdArgs([]any{c.key}, c.options)...)}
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

func (c CmdMSet) Exec() ExecRes {
	return ExecRes{base: c.conn.Cmd("MSET", cmdArgs(nil, c.pairs)...)}
}

// CmdMSetNX prepares MSETNX.
type CmdMSetNX struct {
	conn  CmdConn
	pairs []any
}

func (q CmdConn) MSetNX(pairs ...any) CmdMSetNX {
	return CmdMSetNX{conn: q, pairs: slices.Clone(pairs)}
}

func (c CmdMSetNX) Exec() ExecRes {
	return ExecRes{base: c.conn.Cmd("MSETNX", cmdArgs(nil, c.pairs)...)}
}

// CmdIncr prepares INCR.
type CmdIncr struct {
	conn CmdConn
	key  string
}

func (q CmdConn) Incr(key string) CmdIncr {
	return CmdIncr{conn: q, key: key}
}

func (c CmdIncr) Exec() ExecRes {
	return ExecRes{base: c.conn.Cmd("INCR", []any{c.key}...)}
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

func (c CmdIncrBy) Exec() ExecRes {
	return ExecRes{base: c.conn.Cmd("INCRBY", []any{c.key, c.amount}...)}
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

func (c CmdIncrByFloat) Exec() ExecRes {
	return ExecRes{base: c.conn.Cmd("INCRBYFLOAT", []any{c.key, c.amount}...)}
}

// CmdDecr prepares DECR.
type CmdDecr struct {
	conn CmdConn
	key  string
}

func (q CmdConn) Decr(key string) CmdDecr {
	return CmdDecr{conn: q, key: key}
}

func (c CmdDecr) Exec() ExecRes {
	return ExecRes{base: c.conn.Cmd("DECR", []any{c.key}...)}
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

func (c CmdDecrBy) Exec() ExecRes {
	return ExecRes{base: c.conn.Cmd("DECRBY", []any{c.key, c.amount}...)}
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

func (c CmdAppend) Exec() ExecRes {
	return ExecRes{base: c.conn.Cmd("APPEND", []any{c.key, c.value}...)}
}

// CmdStrLen prepares STRLEN.
type CmdStrLen struct {
	conn CmdConn
	key  string
}

func (q CmdConn) StrLen(key string) CmdStrLen {
	return CmdStrLen{conn: q, key: key}
}

func (c CmdStrLen) Exec() ExecRes {
	return ExecRes{base: c.conn.Cmd("STRLEN", []any{c.key}...)}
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

func (c CmdGetRange) Exec() ExecRes {
	return ExecRes{base: c.conn.Cmd("GETRANGE", []any{c.key, c.start, c.stop}...)}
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

func (c CmdSetRange) Exec() ExecRes {
	return ExecRes{base: c.conn.Cmd("SETRANGE", []any{c.key, c.offset, c.value}...)}
}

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

func (c CmdHSet) Exec() ExecRes {
	return ExecRes{base: c.conn.Cmd("HSET", cmdArgs([]any{c.key}, c.fields)...)}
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

func (c CmdHSetNX) Exec() ExecRes {
	return ExecRes{base: c.conn.Cmd("HSETNX", []any{c.key, c.field, c.value}...)}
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

func (c CmdHGet) Exec() ExecRes {
	return ExecRes{base: c.conn.Cmd("HGET", []any{c.key, c.field}...)}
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

func (c CmdHDel) Exec() ExecRes {
	return ExecRes{base: c.conn.Cmd("HDEL", cmdArgs([]any{c.key}, c.fields)...)}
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

func (c CmdHExists) Exec() ExecRes {
	return ExecRes{base: c.conn.Cmd("HEXISTS", []any{c.key, c.field}...)}
}

// CmdHLen prepares HLEN.
type CmdHLen struct {
	conn CmdConn
	key  string
}

func (q CmdConn) HLen(key string) CmdHLen {
	return CmdHLen{conn: q, key: key}
}

func (c CmdHLen) Exec() ExecRes {
	return ExecRes{base: c.conn.Cmd("HLEN", []any{c.key}...)}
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

func (c CmdHIncrBy) Exec() ExecRes {
	return ExecRes{base: c.conn.Cmd("HINCRBY", []any{c.key, c.field, c.amount}...)}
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

func (c CmdHIncrByFloat) Exec() ExecRes {
	return ExecRes{base: c.conn.Cmd("HINCRBYFLOAT", []any{c.key, c.field, c.amount}...)}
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

// Lists.

// CmdLPush prepares LPUSH.
type CmdLPush struct {
	conn   CmdConn
	key    string
	values []any
}

func (q CmdConn) LPush(key string, values ...any) CmdLPush {
	return CmdLPush{conn: q, key: key, values: slices.Clone(values)}
}

func (c CmdLPush) Exec() ExecRes {
	return ExecRes{base: c.conn.Cmd("LPUSH", cmdArgs([]any{c.key}, c.values)...)}
}

// CmdRPush prepares RPUSH.
type CmdRPush struct {
	conn   CmdConn
	key    string
	values []any
}

func (q CmdConn) RPush(key string, values ...any) CmdRPush {
	return CmdRPush{conn: q, key: key, values: slices.Clone(values)}
}

func (c CmdRPush) Exec() ExecRes {
	return ExecRes{base: c.conn.Cmd("RPUSH", cmdArgs([]any{c.key}, c.values)...)}
}

// CmdLPop prepares LPOP.
type CmdLPop struct {
	conn  CmdConn
	key   string
	count []int64
}

func (q CmdConn) LPop(key string, count ...int64) CmdLPop {
	return CmdLPop{conn: q, key: key, count: slices.Clone(count)}
}

func (c CmdLPop) Exec() MGetRes {
	return MGetRes{base: c.conn.Cmd("LPOP", cmdArgs([]any{c.key}, c.count)...)}
}

// CmdRPop prepares RPOP.
type CmdRPop struct {
	conn  CmdConn
	key   string
	count []int64
}

func (q CmdConn) RPop(key string, count ...int64) CmdRPop {
	return CmdRPop{conn: q, key: key, count: slices.Clone(count)}
}

func (c CmdRPop) Exec() MGetRes {
	return MGetRes{base: c.conn.Cmd("RPOP", cmdArgs([]any{c.key}, c.count)...)}
}

// CmdLRange prepares LRANGE.
type CmdLRange struct {
	conn  CmdConn
	key   string
	start int64
	stop  int64
}

func (q CmdConn) LRange(key string, start, stop int64) CmdLRange {
	return CmdLRange{conn: q, key: key, start: start, stop: stop}
}

func (c CmdLRange) Exec() MGetRes {
	return MGetRes{base: c.conn.Cmd("LRANGE", []any{c.key, c.start, c.stop}...)}
}

// CmdLLen prepares LLEN.
type CmdLLen struct {
	conn CmdConn
	key  string
}

func (q CmdConn) LLen(key string) CmdLLen {
	return CmdLLen{conn: q, key: key}
}

func (c CmdLLen) Exec() ExecRes {
	return ExecRes{base: c.conn.Cmd("LLEN", []any{c.key}...)}
}

// CmdLIndex prepares LINDEX.
type CmdLIndex struct {
	conn  CmdConn
	key   string
	index int64
}

func (q CmdConn) LIndex(key string, index int64) CmdLIndex {
	return CmdLIndex{conn: q, key: key, index: index}
}

func (c CmdLIndex) Exec() ExecRes {
	return ExecRes{base: c.conn.Cmd("LINDEX", []any{c.key, c.index}...)}
}

// CmdLSet prepares LSET.
type CmdLSet struct {
	conn  CmdConn
	key   string
	index int64
	value any
}

func (q CmdConn) LSet(key string, index int64, value any) CmdLSet {
	return CmdLSet{conn: q, key: key, index: index, value: value}
}

func (c CmdLSet) Exec() ExecRes {
	return ExecRes{base: c.conn.Cmd("LSET", []any{c.key, c.index, c.value}...)}
}

// CmdLRem prepares LREM.
type CmdLRem struct {
	conn  CmdConn
	key   string
	count int64
	value any
}

func (q CmdConn) LRem(key string, count int64, value any) CmdLRem {
	return CmdLRem{conn: q, key: key, count: count, value: value}
}

func (c CmdLRem) Exec() ExecRes {
	return ExecRes{base: c.conn.Cmd("LREM", []any{c.key, c.count, c.value}...)}
}

// CmdLTrim prepares LTRIM.
type CmdLTrim struct {
	conn  CmdConn
	key   string
	start int64
	stop  int64
}

func (q CmdConn) LTrim(key string, start, stop int64) CmdLTrim {
	return CmdLTrim{conn: q, key: key, start: start, stop: stop}
}

func (c CmdLTrim) Exec() ExecRes {
	return ExecRes{base: c.conn.Cmd("LTRIM", []any{c.key, c.start, c.stop}...)}
}

// CmdLMove prepares LMOVE.
type CmdLMove struct {
	conn        CmdConn
	source      string
	destination string
	from        string
	to          string
}

func (q CmdConn) LMove(source, destination, from, to string) CmdLMove {
	return CmdLMove{conn: q, source: source, destination: destination, from: from, to: to}
}

func (c CmdLMove) Exec() ExecRes {
	return ExecRes{base: c.conn.Cmd("LMOVE", []any{c.source, c.destination, c.from, c.to}...)}
}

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

func (c CmdSAdd) Exec() ExecRes {
	return ExecRes{base: c.conn.Cmd("SADD", cmdArgs([]any{c.key}, c.members)...)}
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

func (c CmdSRem) Exec() ExecRes {
	return ExecRes{base: c.conn.Cmd("SREM", cmdArgs([]any{c.key}, c.members)...)}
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

func (c CmdSIsMember) Exec() ExecRes {
	return ExecRes{base: c.conn.Cmd("SISMEMBER", []any{c.key, c.member}...)}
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

func (c CmdSCard) Exec() ExecRes {
	return ExecRes{base: c.conn.Cmd("SCARD", []any{c.key}...)}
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

func (c CmdSMove) Exec() ExecRes {
	return ExecRes{base: c.conn.Cmd("SMOVE", []any{c.source, c.destination, c.member}...)}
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

// Sorted sets.

// CmdZAdd prepares ZADD.
type CmdZAdd struct {
	conn    CmdConn
	key     string
	entries []any
}

func (q CmdConn) ZAdd(key string, entries ...any) CmdZAdd {
	return CmdZAdd{conn: q, key: key, entries: slices.Clone(entries)}
}

func (c CmdZAdd) Exec() ExecRes {
	return ExecRes{base: c.conn.Cmd("ZADD", cmdArgs([]any{c.key}, c.entries)...)}
}

// CmdZRem prepares ZREM.
type CmdZRem struct {
	conn    CmdConn
	key     string
	members []any
}

func (q CmdConn) ZRem(key string, members ...any) CmdZRem {
	return CmdZRem{conn: q, key: key, members: slices.Clone(members)}
}

func (c CmdZRem) Exec() ExecRes {
	return ExecRes{base: c.conn.Cmd("ZREM", cmdArgs([]any{c.key}, c.members)...)}
}

// CmdZScore prepares ZSCORE.
type CmdZScore struct {
	conn   CmdConn
	key    string
	member any
}

func (q CmdConn) ZScore(key string, member any) CmdZScore {
	return CmdZScore{conn: q, key: key, member: member}
}

func (c CmdZScore) Exec() ExecRes {
	return ExecRes{base: c.conn.Cmd("ZSCORE", []any{c.key, c.member}...)}
}

// CmdZMScore prepares ZMSCORE.
type CmdZMScore struct {
	conn    CmdConn
	key     string
	members []any
}

func (q CmdConn) ZMScore(key string, members ...any) CmdZMScore {
	return CmdZMScore{conn: q, key: key, members: slices.Clone(members)}
}

func (c CmdZMScore) Exec() MGetRes {
	return MGetRes{base: c.conn.Cmd("ZMSCORE", cmdArgs([]any{c.key}, c.members)...)}
}

// CmdZRange prepares ZRANGE.
type CmdZRange struct {
	conn    CmdConn
	key     string
	start   any
	stop    any
	options []any
}

func (q CmdConn) ZRange(key string, start, stop any, options ...any) CmdZRange {
	return CmdZRange{conn: q, key: key, start: start, stop: stop, options: slices.Clone(options)}
}

func (c CmdZRange) Exec() ScoredRes {
	return ScoredRes{base: c.conn.Cmd("ZRANGE", cmdArgs([]any{c.key, c.start, c.stop}, c.options)...)}
}

// WithScores includes each member's score in the reply.
func (c CmdZRange) WithScores() CmdZRange {
	c.options = slices.Concat(c.options, []any{"WITHSCORES"})
	return c
}

// CmdZRank prepares ZRANK.
type CmdZRank struct {
	conn   CmdConn
	key    string
	member any
}

func (q CmdConn) ZRank(key string, member any) CmdZRank {
	return CmdZRank{conn: q, key: key, member: member}
}

func (c CmdZRank) Exec() ExecRes {
	return ExecRes{base: c.conn.Cmd("ZRANK", []any{c.key, c.member}...)}
}

// CmdZRevRank prepares ZREVRANK.
type CmdZRevRank struct {
	conn   CmdConn
	key    string
	member any
}

func (q CmdConn) ZRevRank(key string, member any) CmdZRevRank {
	return CmdZRevRank{conn: q, key: key, member: member}
}

func (c CmdZRevRank) Exec() ExecRes {
	return ExecRes{base: c.conn.Cmd("ZREVRANK", []any{c.key, c.member}...)}
}

// CmdZCard prepares ZCARD.
type CmdZCard struct {
	conn CmdConn
	key  string
}

func (q CmdConn) ZCard(key string) CmdZCard {
	return CmdZCard{conn: q, key: key}
}

func (c CmdZCard) Exec() ExecRes {
	return ExecRes{base: c.conn.Cmd("ZCARD", []any{c.key}...)}
}

// CmdZCount prepares ZCOUNT.
type CmdZCount struct {
	conn CmdConn
	key  string
	min  any
	max  any
}

func (q CmdConn) ZCount(key string, min, max any) CmdZCount {
	return CmdZCount{conn: q, key: key, min: min, max: max}
}

func (c CmdZCount) Exec() ExecRes {
	return ExecRes{base: c.conn.Cmd("ZCOUNT", []any{c.key, c.min, c.max}...)}
}

// CmdZIncrBy prepares ZINCRBY.
type CmdZIncrBy struct {
	conn   CmdConn
	key    string
	amount float64
	member any
}

func (q CmdConn) ZIncrBy(key string, amount float64, member any) CmdZIncrBy {
	return CmdZIncrBy{conn: q, key: key, amount: amount, member: member}
}

func (c CmdZIncrBy) Exec() ExecRes {
	return ExecRes{base: c.conn.Cmd("ZINCRBY", []any{c.key, c.amount, c.member}...)}
}

// CmdZPopMin prepares ZPOPMIN.
type CmdZPopMin struct {
	conn  CmdConn
	key   string
	count []int64
}

func (q CmdConn) ZPopMin(key string, count ...int64) CmdZPopMin {
	return CmdZPopMin{conn: q, key: key, count: slices.Clone(count)}
}

func (c CmdZPopMin) Exec() ScoredRes {
	return ScoredRes{base: c.conn.Cmd("ZPOPMIN", cmdArgs([]any{c.key}, c.count)...)}
}

// CmdZPopMax prepares ZPOPMAX.
type CmdZPopMax struct {
	conn  CmdConn
	key   string
	count []int64
}

func (q CmdConn) ZPopMax(key string, count ...int64) CmdZPopMax {
	return CmdZPopMax{conn: q, key: key, count: slices.Clone(count)}
}

func (c CmdZPopMax) Exec() ScoredRes {
	return ScoredRes{base: c.conn.Cmd("ZPOPMAX", cmdArgs([]any{c.key}, c.count)...)}
}

// CmdZRemRangeByRank prepares ZREMRANGEBYRANK.
type CmdZRemRangeByRank struct {
	conn  CmdConn
	key   string
	start int64
	stop  int64
}

func (q CmdConn) ZRemRangeByRank(key string, start, stop int64) CmdZRemRangeByRank {
	return CmdZRemRangeByRank{conn: q, key: key, start: start, stop: stop}
}

func (c CmdZRemRangeByRank) Exec() ExecRes {
	return ExecRes{base: c.conn.Cmd("ZREMRANGEBYRANK", []any{c.key, c.start, c.stop}...)}
}

// CmdZRemRangeByScore prepares ZREMRANGEBYSCORE.
type CmdZRemRangeByScore struct {
	conn CmdConn
	key  string
	min  any
	max  any
}

func (q CmdConn) ZRemRangeByScore(key string, min, max any) CmdZRemRangeByScore {
	return CmdZRemRangeByScore{conn: q, key: key, min: min, max: max}
}

func (c CmdZRemRangeByScore) Exec() ExecRes {
	return ExecRes{base: c.conn.Cmd("ZREMRANGEBYSCORE", []any{c.key, c.min, c.max}...)}
}

// CmdZScan prepares ZSCAN.
type CmdZScan struct {
	conn    CmdConn
	key     string
	cursor  uint64
	options []any
}

func (q CmdConn) ZScan(key string, cursor uint64, options ...any) CmdZScan {
	return CmdZScan{conn: q, key: key, cursor: cursor, options: slices.Clone(options)}
}

func (c CmdZScan) Exec() ScanRes {
	return ScanRes{base: c.conn.Cmd("ZSCAN", cmdArgs([]any{c.key, c.cursor}, c.options)...)}
}

// Geospatial.

// CmdGeoAdd prepares GEOADD.
type CmdGeoAdd struct {
	conn    CmdConn
	key     string
	entries []any
}

func (q CmdConn) GeoAdd(key string, entries ...any) CmdGeoAdd {
	return CmdGeoAdd{conn: q, key: key, entries: slices.Clone(entries)}
}

func (c CmdGeoAdd) Exec() ExecRes {
	return ExecRes{base: c.conn.Cmd("GEOADD", cmdArgs([]any{c.key}, c.entries)...)}
}

// CmdGeoPos prepares GEOPOS.
type CmdGeoPos struct {
	conn    CmdConn
	key     string
	members []any
}

func (q CmdConn) GeoPos(key string, members ...any) CmdGeoPos {
	return CmdGeoPos{conn: q, key: key, members: slices.Clone(members)}
}

func (c CmdGeoPos) Exec() MGetRes {
	return MGetRes{base: c.conn.Cmd("GEOPOS", cmdArgs([]any{c.key}, c.members)...)}
}

// CmdGeoDist prepares GEODIST.
type CmdGeoDist struct {
	conn   CmdConn
	key    string
	first  any
	second any
	unit   []string
}

func (q CmdConn) GeoDist(key string, first, second any, unit ...string) CmdGeoDist {
	return CmdGeoDist{conn: q, key: key, first: first, second: second, unit: slices.Clone(unit)}
}

func (c CmdGeoDist) Exec() ExecRes {
	return ExecRes{base: c.conn.Cmd("GEODIST", cmdArgs([]any{c.key, c.first, c.second}, c.unit)...)}
}

// CmdGeoHash prepares GEOHASH.
type CmdGeoHash struct {
	conn    CmdConn
	key     string
	members []any
}

func (q CmdConn) GeoHash(key string, members ...any) CmdGeoHash {
	return CmdGeoHash{conn: q, key: key, members: slices.Clone(members)}
}

func (c CmdGeoHash) Exec() MGetRes {
	return MGetRes{base: c.conn.Cmd("GEOHASH", cmdArgs([]any{c.key}, c.members)...)}
}

// CmdGeoSearch prepares GEOSEARCH.
type CmdGeoSearch struct {
	conn    CmdConn
	key     string
	options []any
}

func (q CmdConn) GeoSearch(key string, options ...any) CmdGeoSearch {
	return CmdGeoSearch{conn: q, key: key, options: slices.Clone(options)}
}

func (c CmdGeoSearch) Exec() GeoSearchRes {
	return GeoSearchRes{base: c.conn.Cmd("GEOSEARCH", cmdArgs([]any{c.key}, c.options)...)}
}

// WithDist includes the distance from the search center.
func (c CmdGeoSearch) WithDist() CmdGeoSearch {
	c.options = slices.Concat(c.options, []any{"WITHDIST"})
	return c
}

// WithHash includes the raw geohash score.
func (c CmdGeoSearch) WithHash() CmdGeoSearch {
	c.options = slices.Concat(c.options, []any{"WITHHASH"})
	return c
}

// WithCoord includes the longitude and latitude.
func (c CmdGeoSearch) WithCoord() CmdGeoSearch {
	c.options = slices.Concat(c.options, []any{"WITHCOORD"})
	return c
}

// CmdGeoSearchStore prepares GEOSEARCHSTORE.
type CmdGeoSearchStore struct {
	conn        CmdConn
	destination string
	source      string
	options     []any
}

func (q CmdConn) GeoSearchStore(destination, source string, options ...any) CmdGeoSearchStore {
	return CmdGeoSearchStore{conn: q, destination: destination, source: source, options: slices.Clone(options)}
}

func (c CmdGeoSearchStore) Exec() ExecRes {
	return ExecRes{base: c.conn.Cmd("GEOSEARCHSTORE", cmdArgs([]any{c.destination, c.source}, c.options)...)}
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

func (c CmdXAdd) Exec() ExecRes {
	return ExecRes{base: c.conn.Cmd("XADD", cmdArgs([]any{c.key, c.id}, c.fields)...)}
}

// CmdXLen prepares XLEN.
type CmdXLen struct {
	conn CmdConn
	key  string
}

func (q CmdConn) XLen(key string) CmdXLen {
	return CmdXLen{conn: q, key: key}
}

func (c CmdXLen) Exec() ExecRes {
	return ExecRes{base: c.conn.Cmd("XLEN", []any{c.key}...)}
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

func (c CmdXAck) Exec() ExecRes {
	return ExecRes{base: c.conn.Cmd("XACK", cmdArgs([]any{c.key, c.group}, c.ids)...)}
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

func (c CmdXDel) Exec() ExecRes {
	return ExecRes{base: c.conn.Cmd("XDEL", cmdArgs([]any{c.key}, c.ids)...)}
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

func (c CmdXTrim) Exec() ExecRes {
	return ExecRes{base: c.conn.Cmd("XTRIM", cmdArgs([]any{c.key}, c.options)...)}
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

// Transactions, Lua and publishing.

// CmdWatch prepares WATCH.
type CmdWatch struct {
	conn CmdConn
	keys []string
}

func (q CmdConn) Watch(keys ...string) CmdWatch {
	return CmdWatch{conn: q, keys: slices.Clone(keys)}
}

func (c CmdWatch) Exec() ExecRes {
	return ExecRes{base: c.conn.Cmd("WATCH", cmdArgs(nil, c.keys)...)}
}

// CmdUnwatch prepares UNWATCH.
type CmdUnwatch struct{ conn CmdConn }

func (q CmdConn) Unwatch() CmdUnwatch {
	return CmdUnwatch{conn: q}
}

func (c CmdUnwatch) Exec() ExecRes {
	return ExecRes{base: c.conn.Cmd("UNWATCH")}
}

// CmdMulti prepares MULTI.
type CmdMulti struct{ conn CmdConn }

func (q CmdConn) Multi() CmdMulti {
	return CmdMulti{conn: q}
}

func (c CmdMulti) Exec() ExecRes {
	return ExecRes{base: c.conn.Cmd("MULTI")}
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

func (c CmdDiscard) Exec() ExecRes {
	return ExecRes{base: c.conn.Cmd("DISCARD")}
}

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

// CmdPublish prepares PUBLISH.
type CmdPublish struct {
	conn    CmdConn
	channel string
	message any
}

func (q CmdConn) Publish(channel string, message any) CmdPublish {
	return CmdPublish{conn: q, channel: channel, message: message}
}

func (c CmdPublish) Exec() ExecRes {
	return ExecRes{base: c.conn.Cmd("PUBLISH", []any{c.channel, c.message}...)}
}

// CmdSPublish prepares SPUBLISH.
type CmdSPublish struct {
	conn    CmdConn
	channel string
	message any
}

func (q CmdConn) SPublish(channel string, message any) CmdSPublish {
	return CmdSPublish{conn: q, channel: channel, message: message}
}

func (c CmdSPublish) Exec() ExecRes {
	return ExecRes{base: c.conn.Cmd("SPUBLISH", []any{c.channel, c.message}...)}
}
