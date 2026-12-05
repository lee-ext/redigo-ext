package redix

import "slices"

// CmdGetBit prepares GETBIT.
type CmdGetBit struct {
	conn   CmdConn
	key    string
	offset int64
}

func (q CmdConn) GetBit(key string, offset int64) CmdGetBit {
	return CmdGetBit{conn: q, key: key, offset: offset}
}

func (c CmdGetBit) Exec() OneRes {
	return OneRes{base: c.conn.Cmd("GETBIT", c.key, c.offset)}
}

// CmdSetBit prepares SETBIT.
type CmdSetBit struct {
	conn   CmdConn
	key    string
	offset int64
	bit    int64
}

func (q CmdConn) SetBit(key string, offset, bit int64) CmdSetBit {
	return CmdSetBit{conn: q, key: key, offset: offset, bit: bit}
}

// Exec returns the previous bit at the offset.
func (c CmdSetBit) Exec() OneRes {
	return OneRes{base: c.conn.Cmd("SETBIT", c.key, c.offset, c.bit)}
}

// CmdBitCount prepares BITCOUNT.
type CmdBitCount struct {
	conn    CmdConn
	key     string
	options []any
}

// BitCount accepts an optional start, end, and unit (BYTE or BIT).
func (q CmdConn) BitCount(key string, options ...any) CmdBitCount {
	return CmdBitCount{conn: q, key: key, options: slices.Clone(options)}
}

func (c CmdBitCount) Exec() OneRes {
	return OneRes{base: c.conn.Cmd("BITCOUNT", cmdArgs([]any{c.key}, c.options)...)}
}

// CmdBitPos prepares BITPOS.
type CmdBitPos struct {
	conn    CmdConn
	key     string
	bit     int64
	options []any
}

// BitPos accepts an optional start, end, and unit (BYTE or BIT).
func (q CmdConn) BitPos(key string, bit int64, options ...any) CmdBitPos {
	return CmdBitPos{conn: q, key: key, bit: bit, options: slices.Clone(options)}
}

func (c CmdBitPos) Exec() OneRes {
	return OneRes{base: c.conn.Cmd("BITPOS", cmdArgs([]any{c.key, c.bit}, c.options)...)}
}

// CmdBitOp prepares BITOP.
type CmdBitOp struct {
	conn        CmdConn
	operation   string
	destination string
	sources     []string
}

func (q CmdConn) BitOp(operation, destination string, sources ...string) CmdBitOp {
	return CmdBitOp{conn: q, operation: operation, destination: destination, sources: slices.Clone(sources)}
}

func (c CmdBitOp) Exec() OneRes {
	return OneRes{base: c.conn.Cmd("BITOP", cmdArgs([]any{c.operation, c.destination}, c.sources)...)}
}

// CmdBitField prepares ordered bitfield reads and writes.
type CmdBitField struct {
	conn CmdConn
	key  string
	ops  []any
}

func (q CmdConn) BitField(key string) CmdBitField {
	return CmdBitField{conn: q, key: key}
}

// Get reads an integer. An offset such as "#1" is scaled by the encoding width.
func (c CmdBitField) Get(encoding string, offset any) CmdBitField {
	c.ops = slices.Concat(c.ops, []any{"GET", encoding, offset})
	return c
}

// Set writes an integer and returns its previous value.
func (c CmdBitField) Set(encoding string, offset any, value int64) CmdBitField {
	c.ops = slices.Concat(c.ops, []any{"SET", encoding, offset, value})
	return c
}

// IncrBy increments an integer and returns its new value.
func (c CmdBitField) IncrBy(encoding string, offset any, increment int64) CmdBitField {
	c.ops = slices.Concat(c.ops, []any{"INCRBY", encoding, offset, increment})
	return c
}

// Overflow sets the mode (WRAP, SAT, or FAIL) for subsequent writes.
func (c CmdBitField) Overflow(mode string) CmdBitField {
	c.ops = slices.Concat(c.ops, []any{"OVERFLOW", mode})
	return c
}

// Exec returns subcommand results in order. Overflow with FAIL produces a null
// item, reported by MGet with a false presence flag.
func (c CmdBitField) Exec() MGetRes {
	return MGetRes{base: c.conn.Cmd("BITFIELD", cmdArgs([]any{c.key}, c.ops)...)}
}

// CmdBitFieldRO prepares ordered, read-only bitfield operations.
type CmdBitFieldRO struct {
	conn CmdConn
	key  string
	ops  []any
}

func (q CmdConn) BitFieldRO(key string) CmdBitFieldRO {
	return CmdBitFieldRO{conn: q, key: key}
}

func (c CmdBitFieldRO) Get(encoding string, offset any) CmdBitFieldRO {
	c.ops = slices.Concat(c.ops, []any{"GET", encoding, offset})
	return c
}

func (c CmdBitFieldRO) Exec() MGetRes {
	return MGetRes{base: c.conn.Cmd("BITFIELD_RO", cmdArgs([]any{c.key}, c.ops)...)}
}
