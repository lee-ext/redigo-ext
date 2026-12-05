package redix

import (
	"slices"
	"time"
)

// Lists.

// ListPopRes decodes a list key and the element popped by BLPOP or BRPOP.
type ListPopRes struct{ base BaseRes }

func (r ListPopRes) Get[T RedisType]() (T, bool, error) { return r.base.Get[T]() }

// GetT2 returns the key, the element, and their presence flags.
// A server timeout leaves both flags false.
func (r ListPopRes) GetT2[R0, R1 RedisType]() (T2[R0, R1], [2]bool, error) {
	return r.base.GetT2[R0, R1]()
}

// ListMPopRes decodes the list key and the elements popped by LMPOP.
type ListMPopRes struct{ base BaseRes }

func (r ListMPopRes) Get[T RedisType]() (T, bool, error) { return r.base.Get[T]() }

// GetT2 returns the key and the nested reply. Use Value for the elements.
func (r ListMPopRes) GetT2[R0, R1 RedisType]() (T2[R0, R1], [2]bool, error) {
	return r.base.GetT2[R0, R1]()
}

// MGet returns the key and a new slice of decoded elements, with one presence
// flag per element. When all lists are empty, it returns a zero tuple and nil flags.
func (r ListMPopRes) MGet[T RedisType]() (T2[string, []T], []bool, error) {
	type R = T2[string, []T]
	row, present, err := r.base.GetT2[string, Value]()
	if err != nil || !present[0] || !present[1] {
		return R{}, nil, err
	}
	values, found, err := (BaseRes{data: row.V1}).MGet[T]()
	if err != nil {
		return R{}, nil, err
	}
	return R{V0: row.V0, V1: values}, found, nil
}

// CmdLPush prepares LPUSH.
type CmdLPush struct {
	conn   CmdConn
	key    string
	values []any
}

func (q CmdConn) LPush(key string, values ...any) CmdLPush {
	return CmdLPush{conn: q, key: key, values: slices.Clone(values)}
}

func (c CmdLPush) Exec() OneRes {
	return OneRes{base: c.conn.Cmd("LPUSH", cmdArgs([]any{c.key}, c.values)...)}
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

func (c CmdRPush) Exec() OneRes {
	return OneRes{base: c.conn.Cmd("RPUSH", cmdArgs([]any{c.key}, c.values)...)}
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

// CmdBLPop prepares BLPOP.
type CmdBLPop struct {
	conn    CmdConn
	timeout time.Duration
	keys    []string
}

// BLPop waits for an element at the head of the first nonempty list.
// A zero timeout waits indefinitely on the server.
func (q CmdConn) BLPop(timeout time.Duration, keys ...string) CmdBLPop {
	return CmdBLPop{conn: q, timeout: timeout, keys: slices.Clone(keys)}
}

func (c CmdBLPop) Exec() ListPopRes {
	args := append(cmdArgs(nil, c.keys), c.timeout.Seconds())
	return ListPopRes{base: c.conn.Cmd("BLPOP", args...)}
}

// CmdBRPop prepares BRPOP.
type CmdBRPop struct {
	conn    CmdConn
	timeout time.Duration
	keys    []string
}

// BRPop waits for an element at the tail of the first nonempty list.
// A zero timeout waits indefinitely on the server.
func (q CmdConn) BRPop(timeout time.Duration, keys ...string) CmdBRPop {
	return CmdBRPop{conn: q, timeout: timeout, keys: slices.Clone(keys)}
}

func (c CmdBRPop) Exec() ListPopRes {
	args := append(cmdArgs(nil, c.keys), c.timeout.Seconds())
	return ListPopRes{base: c.conn.Cmd("BRPOP", args...)}
}

// CmdLMPop prepares LMPOP.
type CmdLMPop struct {
	conn     CmdConn
	side     string
	keys     []string
	count    int64
	hasCount bool
}

// LMPop prepares a pop from the first nonempty list, using LEFT or RIGHT.
func (q CmdConn) LMPop(side string, keys ...string) CmdLMPop {
	return CmdLMPop{conn: q, side: side, keys: slices.Clone(keys)}
}

// Count sets the maximum number of elements to pop. The server default is one.
func (c CmdLMPop) Count(count int64) CmdLMPop {
	c.count, c.hasCount = count, true
	return c
}

func (c CmdLMPop) Exec() ListMPopRes {
	args := make([]any, 0, len(c.keys)+4)
	args = append(args, len(c.keys))
	for _, key := range c.keys {
		args = append(args, key)
	}
	args = append(args, c.side)
	if c.hasCount {
		args = append(args, "COUNT", c.count)
	}
	return ListMPopRes{base: c.conn.Cmd("LMPOP", args...)}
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

func (c CmdLLen) Exec() OneRes {
	return OneRes{base: c.conn.Cmd("LLEN", []any{c.key}...)}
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

func (c CmdLIndex) Exec() OneRes {
	return OneRes{base: c.conn.Cmd("LINDEX", []any{c.key, c.index}...)}
}

// CmdLInsert prepares LINSERT.
type CmdLInsert struct {
	conn  CmdConn
	key   string
	where string
	pivot any
	value any
}

// LInsert inserts value BEFORE or AFTER the first occurrence of pivot.
func (q CmdConn) LInsert(key, where string, pivot, value any) CmdLInsert {
	return CmdLInsert{conn: q, key: key, where: where, pivot: pivot, value: value}
}

func (c CmdLInsert) Exec() OneRes {
	return OneRes{base: c.conn.Cmd("LINSERT", c.key, c.where, c.pivot, c.value)}
}

// CmdLPos prepares LPOS.
type CmdLPos struct {
	conn      CmdConn
	key       string
	element   any
	rank      int64
	count     int64
	maxLen    int64
	hasRank   bool
	hasCount  bool
	hasMaxLen bool
}

// LPos prepares a search for the index of element in a list.
func (q CmdConn) LPos(key string, element any) CmdLPos {
	return CmdLPos{conn: q, key: key, element: element}
}

// Rank selects the first match to return. A negative rank searches from the tail.
func (c CmdLPos) Rank(rank int64) CmdLPos {
	c.rank, c.hasRank = rank, true
	return c
}

// Count returns up to count indexes as an array. Zero returns all matches.
func (c CmdLPos) Count(count int64) CmdLPos {
	c.count, c.hasCount = count, true
	return c
}

// MaxLen limits how many list elements the server examines. Zero scans the full list.
func (c CmdLPos) MaxLen(maxLen int64) CmdLPos {
	c.maxLen, c.hasMaxLen = maxLen, true
	return c
}

func (c CmdLPos) Exec() MGetRes {
	args := make([]any, 0, 8)
	args = append(args, c.key, c.element)
	if c.hasRank {
		args = append(args, "RANK", c.rank)
	}
	if c.hasCount {
		args = append(args, "COUNT", c.count)
	}
	if c.hasMaxLen {
		args = append(args, "MAXLEN", c.maxLen)
	}
	return MGetRes{base: c.conn.Cmd("LPOS", args...)}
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

func (c CmdLSet) Exec() OneRes {
	return OneRes{base: c.conn.Cmd("LSET", []any{c.key, c.index, c.value}...)}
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

func (c CmdLRem) Exec() OneRes {
	return OneRes{base: c.conn.Cmd("LREM", []any{c.key, c.count, c.value}...)}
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

func (c CmdLTrim) Exec() OneRes {
	return OneRes{base: c.conn.Cmd("LTRIM", []any{c.key, c.start, c.stop}...)}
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

func (c CmdLMove) Exec() OneRes {
	return OneRes{base: c.conn.Cmd("LMOVE", []any{c.source, c.destination, c.from, c.to}...)}
}

// CmdBLMove prepares BLMOVE.
type CmdBLMove struct {
	conn        CmdConn
	source      string
	destination string
	from        string
	to          string
	timeout     time.Duration
}

// BLMove waits for an element in source and moves it to destination.
// A zero timeout waits indefinitely on the server.
func (q CmdConn) BLMove(source, destination, from, to string, timeout time.Duration) CmdBLMove {
	return CmdBLMove{conn: q, source: source, destination: destination, from: from, to: to, timeout: timeout}
}

func (c CmdBLMove) Exec() OneRes {
	return OneRes{base: c.conn.Cmd("BLMOVE", c.source, c.destination, c.from, c.to, c.timeout.Seconds())}
}
