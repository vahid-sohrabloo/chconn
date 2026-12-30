package column

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// A NULL in a Map is nil in a row of any type, and the column takes the row back.
func TestMapNullableRowAny(t *testing.T) {
	type row struct {
		P map[string]*int64
		V map[string]int64
	}
	one := int64(1)
	want := map[string]*int64{"a": &one, "null": nil}
	newMap := func() *MapNullable[string, int64] { return NewMapNullable(NewString(), New[int64]().Nullable()) }
	const chType = "Map(String, Nullable(Int64))"
	c := withType(t, newMap(), chType, want, map[string]*int64{})
	require.Equal(t, want, c.RowAny(0))
	require.Equal(t, map[string]*int64{}, c.RowAny(1))
	require.NoError(t, c.AppendAny(c.RowAny(0)))
	require.Equal(t, want, c.RowP(2))
	requireScan[any](t, c, want)
	requireScan(t, c, want)
	requireScan(t, c, map[string]int64{"a": 1, "null": 0})

	v := withType(t, NewVariant(New[int64](), newMap()), "Variant(Int64, "+chType+")", want)
	require.Equal(t, want, v.Row(0))
	require.NoError(t, v.AppendAny(v.Row(0)))
	require.Equal(t, want, v.Row(1))

	of := NewTupleOf[row](newMap(), newMap())
	withType(t, of, "Tuple("+chType+", "+chType+")", row{P: want, V: map[string]int64{"a": 1}})
	require.Equal(t, row{P: want, V: map[string]int64{"a": 1}}, of.Row(0))
	requireScan(t, of, row{P: want, V: map[string]int64{"a": 1}})
}
