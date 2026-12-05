//go:build redix_whitebox

package redix

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestResultNullAndEmptyArrays(t *testing.T) {
	null := receivedResult(nullData, nil)
	empty := receivedResult(Value{raw: []byte("*0\r\n")}, nil)

	values, present, err := null.MGet[string]()
	require.NoError(t, err)
	require.Nil(t, values)
	require.Nil(t, present)
	rows, err := null.MGetT2[string, int64]()
	require.NoError(t, err)
	require.Nil(t, rows)

	values, present, err = empty.MGet[string]()
	require.NoError(t, err)
	require.Equal(t, []string{}, values)
	require.Equal(t, []bool{}, present)
	rows, err = empty.MGetT2[string, int64]()
	require.NoError(t, err)
	require.NotNil(t, rows)
	require.Empty(t, rows)
	_, _, err = empty.GetT2[string, int64]()
	require.ErrorContains(t, err, "expected 2 tuple fields, got 0")
}

func TestResultTupleShapes(t *testing.T) {
	first := []any{[]byte("alice"), int64(1)}
	second := []any{[]byte("bob"), nil}
	nested := resultFromTestReply([]any{first, second}, nil)
	flat := resultFromTestReply([]any{first[0], first[1], second[0], second[1]}, nil)
	want := []T2[T2[string, int64], [2]bool]{
		{V0: T2[string, int64]{V0: "alice", V1: 1}, V1: [2]bool{true, true}},
		{V0: T2[string, int64]{V0: "bob"}, V1: [2]bool{true, false}},
	}

	rows, err := nested.MGetT2[string, int64]()
	require.NoError(t, err)
	require.Equal(t, want, rows)
	rows, err = flat.MGetT2Flat[string, int64]()
	require.NoError(t, err)
	require.Equal(t, want, rows)
	row, present, err := resultFromTestReply(second, nil).GetT2[string, int64]()
	require.NoError(t, err)
	require.Equal(t, want[1].V0, row)
	require.Equal(t, want[1].V1, present)

	_, err = flat.MGetT2[string, int64]()
	require.ErrorContains(t, err, "tuple row 0")
	_, err = nested.MGetT2Flat[string, int64]()
	require.ErrorContains(t, err, "tuple field 0")
	_, err = resultFromTestReply([]any{first[0], first[1], second[0]}, nil).MGetT2Flat[string, int64]()
	require.ErrorContains(t, err, "expected a multiple of 2 tuple elements, got 3")
	_, err = resultFromTestReply([]any{[]any{first[0]}}, nil).MGetT2[string, int64]()
	require.ErrorContains(t, err, "expected 2 tuple fields, got 1")
}

func TestResultTupleWideAndFieldErrors(t *testing.T) {
	values := []any{[]byte("a"), int64(2), int64(3), int64(4), int64(5), int64(6), int64(7), int64(8)}
	row, present, err := resultFromTestReply(values, nil).GetT8[string, int64, int64, int64, int64, int64, int64, int64]()
	require.NoError(t, err)
	require.Equal(t, T8[string, int64, int64, int64, int64, int64, int64, int64]{"a", 2, 3, 4, 5, 6, 7, 8}, row)
	require.Equal(t, [8]bool{true, true, true, true, true, true, true, true}, present)
	nested, err := resultFromTestReply([]any{values, values}, nil).MGetT8[string, int64, int64, int64, int64, int64, int64, int64]()
	require.NoError(t, err)
	flat, err := resultFromTestReply(append(values, values...), nil).MGetT8Flat[string, int64, int64, int64, int64, int64, int64, int64]()
	require.NoError(t, err)
	require.Equal(t, nested, flat)
	require.Len(t, flat, 2)
	require.Equal(t, row, flat[1].V0)
	require.Equal(t, present, flat[1].V1)

	first, second, third := Error("ERR first"), Error("ERR second"), Error("ERR third")
	_, _, err = resultFromTestReply([]any{first, second}, nil).GetT2[string, int64]()
	require.ErrorIs(t, err, first)
	require.ErrorIs(t, err, second)
	_, err = resultFromTestReply([]any{first, second, nil, third}, nil).MGetT2Flat[string, int64]()
	require.ErrorIs(t, err, first)
	require.ErrorIs(t, err, second)
	require.ErrorIs(t, err, third)
	require.ErrorContains(t, err, "tuple row 1")
	require.ErrorContains(t, err, "tuple field 1")
}

func TestResultMapShapes(t *testing.T) {
	nested := resultFromTestReply([]any{
		[]any{"a", int64(42)}, []any{"b", nil}, []any{nil, int64(7)}, []any{"a", int64(7)}, []any{"", int64(0)},
	}, nil)
	flat := resultFromTestReply([]any{"a", int64(42), "b", nil, nil, int64(7), "a", int64(7), "", int64(0)}, nil)
	want := map[string]int64{"a": 7, "": 0}
	got, err := nested.GetMap[string, int64]()
	require.NoError(t, err)
	require.Equal(t, want, got)
	got, err = flat.GetMapFlat[string, int64]()
	require.NoError(t, err)
	require.Equal(t, want, got)

	_, err = flat.GetMap[string, int64]()
	require.ErrorContains(t, err, "map row 0")
	_, err = nested.GetMapFlat[string, int64]()
	require.ErrorContains(t, err, "expected a multiple of 2")
	_, err = resultFromTestReply([]any{[]any{"key", "null"}}, nil).GetMap[string, int64]()
	require.ErrorContains(t, err, "tuple field 1")
	_, err = resultFromTestReply([]any{"key", "null"}, nil).GetMapFlat[string, int64]()
	require.ErrorContains(t, err, "tuple field 1")

	for _, reply := range []any{nil, []any{}} {
		result := resultFromTestReply(reply, nil)
		got, err := result.GetMap[string, int64]()
		require.NoError(t, err)
		require.Equal(t, map[string]int64{}, got)
		got, err = result.GetMapFlat[string, int64]()
		require.NoError(t, err)
		require.Equal(t, map[string]int64{}, got)
	}
}
