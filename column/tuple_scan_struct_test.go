package column

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/chconn-drivers/chconn/v4/types"
)

// A struct of the user with the fields of a types.Tuple2 is by name when an element has
// the name of a field, and by order when none has.
func TestTupleScanIntoStructLikeTuple2(t *testing.T) {
	type user struct{ Col1, Col2 int64 }
	for chType, want := range map[string]user{
		"Tuple(Col2 Int64, extra Int64)":           {0, 20},
		"Tuple(Col2 Int64)":                        {0, 20},
		"Tuple(Col1 Int64, Col2 Int64, Col3 Int8)": {20, 99},
		"Tuple(Col1 Int64, Col2 Int64)":            {20, 99},
		"Tuple(Col2 Int64, Col1 Int64)":            {99, 20},
		"Tuple(a Int64, b Int64)":                  {20, 99},
		"Tuple(Int64, Int64)":                      {20, 99},
	} {
		columns := []ColumnCore{New[int64](), New[int64](), New[int8]()}
		row := []any{int64(20), int64(99), int8(1)}
		c, err := ColumnByType([]byte(chType), 0, false, false, "")
		require.NoError(t, err)
		n := len(c.(*Tuple).Columns())
		var got user
		require.NoError(t, withType(t, NewTuple(columns[:n]...), chType, row[:n]).Scan(0, &got), chType)
		assert.Equal(t, want, got, chType)
	}
}

func TestEmptyTupleScanIntoTuple2(t *testing.T) {
	c := withType(t, NewTuple(NewNothing()), "Tuple()")
	got := types.Tuple2[int64, int64]{Col1: 1, Col2: 2}
	require.EqualError(t, c.Scan(0, &got), "tuple: scan: types.Tuple2[int64,int64] has 2 fields for 0 elements")
	var user struct{ Col1, Col2 int64 }
	require.NoError(t, c.Scan(0, &user))
}

// The paths below p are no elements of the Tuple p, so there is no one value for the field.
func TestJSONTupleWithPathBelowIntoTuple2(t *testing.T) {
	type pair = types.Tuple2[string, int64]
	c := typedJSON(t, "JSON(p Tuple(name String, n Int64), p.extra Int64)")
	require.NoError(t, c.AppendAny(map[string]any{"p": []any{"a", int64(7)}, "p.extra": int64(1)}))
	var got struct {
		P pair `json:"p"`
	}
	require.ErrorContains(t, c.Scan(0, &got), `"p"`)

	c = typedJSON(t, "JSON(p Tuple(name String, n Int64), p.Col2 Int64)")
	require.NoError(t, c.AppendAny(map[string]any{"p": []any{"a", int64(7)}, "p.Col2": int64(1)}))
	require.NoError(t, c.Scan(0, &got))
	require.Equal(t, pair{Col2: 1}, got.P)

	// The path can be below that of the field.
	c = typedJSON(t, "JSON(p Tuple(Int64, Tuple(Int64, Int64)), p.Col2.Col1 Int64)")
	require.NoError(t, c.AppendAny(map[string]any{"p": []any{int64(1), []any{int64(2), int64(3)}}, "p.Col2.Col1": int64(4)}))
	var deep struct {
		P types.Tuple2[int64, types.Tuple2[int64, int64]] `json:"p"`
	}
	require.NoError(t, c.Scan(0, &deep))
	require.EqualValues(t, 4, deep.P.Col2.Col1)

	// A types.Tuple2 has no Col5.
	c = typedJSON(t, "JSON(p Tuple(name String, n Int64), p.Col5 Int64)")
	require.NoError(t, c.AppendAny(map[string]any{"p": []any{"a", int64(7)}, "p.Col5": int64(1)}))
	require.ErrorContains(t, c.Scan(0, &got), `"p"`)
}
