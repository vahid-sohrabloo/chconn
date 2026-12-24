package column

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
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
