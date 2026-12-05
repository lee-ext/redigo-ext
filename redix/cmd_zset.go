package redix

import (
	"slices"
)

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

func (c CmdZAdd) Exec() OneRes {
	return OneRes{base: c.conn.Cmd("ZADD", cmdArgs([]any{c.key}, c.entries)...)}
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

func (c CmdZRem) Exec() OneRes {
	return OneRes{base: c.conn.Cmd("ZREM", cmdArgs([]any{c.key}, c.members)...)}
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

func (c CmdZScore) Exec() OneRes {
	return OneRes{base: c.conn.Cmd("ZSCORE", []any{c.key, c.member}...)}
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

func (c CmdZRank) Exec() OneRes {
	return OneRes{base: c.conn.Cmd("ZRANK", []any{c.key, c.member}...)}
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

func (c CmdZRevRank) Exec() OneRes {
	return OneRes{base: c.conn.Cmd("ZREVRANK", []any{c.key, c.member}...)}
}

// CmdZCard prepares ZCARD.
type CmdZCard struct {
	conn CmdConn
	key  string
}

func (q CmdConn) ZCard(key string) CmdZCard {
	return CmdZCard{conn: q, key: key}
}

func (c CmdZCard) Exec() OneRes {
	return OneRes{base: c.conn.Cmd("ZCARD", []any{c.key}...)}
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

func (c CmdZCount) Exec() OneRes {
	return OneRes{base: c.conn.Cmd("ZCOUNT", []any{c.key, c.min, c.max}...)}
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

func (c CmdZIncrBy) Exec() OneRes {
	return OneRes{base: c.conn.Cmd("ZINCRBY", []any{c.key, c.amount, c.member}...)}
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

func (c CmdZRemRangeByRank) Exec() OneRes {
	return OneRes{base: c.conn.Cmd("ZREMRANGEBYRANK", []any{c.key, c.start, c.stop}...)}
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

func (c CmdZRemRangeByScore) Exec() OneRes {
	return OneRes{base: c.conn.Cmd("ZREMRANGEBYSCORE", []any{c.key, c.min, c.max}...)}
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
