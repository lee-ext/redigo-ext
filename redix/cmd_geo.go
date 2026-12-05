package redix

import (
	"slices"
)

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

func (c CmdGeoAdd) Exec() OneRes {
	return OneRes{base: c.conn.Cmd("GEOADD", cmdArgs([]any{c.key}, c.entries)...)}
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

func (c CmdGeoDist) Exec() OneRes {
	return OneRes{base: c.conn.Cmd("GEODIST", cmdArgs([]any{c.key, c.first, c.second}, c.unit)...)}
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

func (c CmdGeoSearchStore) Exec() OneRes {
	return OneRes{base: c.conn.Cmd("GEOSEARCHSTORE", cmdArgs([]any{c.destination, c.source}, c.options)...)}
}
