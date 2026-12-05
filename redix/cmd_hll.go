package redix

import "slices"

// CmdPFAdd prepares PFADD.
type CmdPFAdd struct {
	conn     CmdConn
	key      string
	elements []any
}

func (q CmdConn) PFAdd(key string, elements ...any) CmdPFAdd {
	return CmdPFAdd{conn: q, key: key, elements: slices.Clone(elements)}
}

// Exec reports whether Redis updated the HyperLogLog.
func (c CmdPFAdd) Exec() OneRes {
	return OneRes{base: c.conn.Cmd("PFADD", cmdArgs([]any{c.key}, c.elements)...)}
}

// CmdPFCount prepares PFCOUNT.
type CmdPFCount struct {
	conn CmdConn
	keys []string
}

func (q CmdConn) PFCount(keys ...string) CmdPFCount {
	return CmdPFCount{conn: q, keys: slices.Clone(keys)}
}

// Exec returns the estimated cardinality of the union.
func (c CmdPFCount) Exec() OneRes {
	return OneRes{base: c.conn.Cmd("PFCOUNT", cmdArgs(nil, c.keys)...)}
}

// CmdPFMerge prepares PFMERGE.
type CmdPFMerge struct {
	conn        CmdConn
	destination string
	sources     []string
}

func (q CmdConn) PFMerge(destination string, sources ...string) CmdPFMerge {
	return CmdPFMerge{conn: q, destination: destination, sources: slices.Clone(sources)}
}

func (c CmdPFMerge) Exec() OneRes {
	return OneRes{base: c.conn.Cmd("PFMERGE", cmdArgs([]any{c.destination}, c.sources)...)}
}
