package redix

// cmdArgs combines fixed and variadic arguments in a new slice.
func cmdArgs[T any](prefix []any, tail []T) []any {
	args := make([]any, len(prefix)+len(tail))
	copy(args, prefix)
	for i, arg := range tail {
		args[len(prefix)+i] = arg
	}
	return args
}

// OneRes decodes a command reply with a single value.
type OneRes struct{ base BaseRes }

func (r OneRes) Get[T RedisType]() (T, bool, error) { return r.base.Get[T]() }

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
