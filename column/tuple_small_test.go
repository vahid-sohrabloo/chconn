package column

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/vahid-sohrabloo/chconn/v3/types"
)

// An empty list of a tuple has no row that could be refused, also in a Tuple1.
func TestVariantEmptyListOfTuple1(t *testing.T) {
	type pair = types.Tuple2[any, string]
	c := NewVariant(New[int64](), NewTuple1(NewTuple2[pair](NewJSON(), NewString())).Array())
	require.NoError(t, c.AppendAny([]pair{}))
	require.NoError(t, c.ValidateInsert())
	require.Equal(t, 1, c.NumRow())
}

// A JSON with rows of text takes no object, so a Variant uses the next member.
func TestVariantObjectAfterJSONText(t *testing.T) {
	type pair = types.Tuple2[int64, any]
	type object struct{ A int64 }
	tuple, next := NewTuple2[pair](New[int64](), NewJSON()), NewTuple2[pair](New[int64](), NewJSON())
	c := NewVariant(tuple, next)
	require.NoError(t, c.AppendAny(pair{Col1: 1, Col2: `{"a": 1}`}))
	for _, v := range []any{map[string]any{"a": int64(1)}, object{1}, &object{1}, JSONValue{}, &JSONValue{}} {
		require.False(t, tuple.col2.col.canAppend(v), "%T", v)
	}
	require.NoError(t, c.AppendAny(pair{Col1: 2, Col2: map[string]any{"a": int64(1)}}))
	require.NoError(t, c.ValidateInsert())
	require.Equal(t, 1, tuple.NumRow())
	require.Equal(t, 1, next.NumRow())
	tuple.Reset()
	require.True(t, tuple.col2.col.canAppend(object{1}))
}

// A type without elements that was refused changes nothing for the next type.
func TestTupleAfterRefusedEmptyType(t *testing.T) {
	type pair = types.Tuple2[int64, int64]
	for _, c := range []ColumnCore{NewTuple(New[int64](), New[int64]()), NewTupleOf[pair](New[int64](), New[int64]())} {
		require.Error(t, c.SetColumnHeader(ColumnHeader{ChType: []byte("Tuple()")}))
		require.NoError(t, c.SetColumnHeader(ColumnHeader{ChType: []byte("Tuple(Int64, Int64)")}))
		require.NoError(t, c.AppendAny([]any{int64(11), int64(22)}))
		var got []int64
		require.NoError(t, c.Scan(0, &got))
		require.Equal(t, []int64{11, 22}, got)
	}
}

// An empty list or map of objects adds no object, also after rows of text.
func TestVariantEmptyObjectsAfterJSONText(t *testing.T) {
	list, tuples := NewJSON().Array(), NewArrayBase(NewTuple(NewJSON()))
	c := NewVariant(list, tuples)
	require.NoError(t, c.AppendAny([]any{"{}"}))
	require.NoError(t, c.AppendAny([]*JSONValue{}))
	require.NoError(t, c.AppendAny([]map[string]any{}))
	require.Equal(t, 3, list.NumRow())
	m := NewMap[string, any](NewString(), NewJSON())
	c = NewVariant(New[int64](), m)
	require.NoError(t, c.AppendAny(map[string]any{"a": "{}"}))
	require.NoError(t, c.AppendAny(map[string]JSONValue{}))
	require.Equal(t, 2, m.NumRow())
}
