package column

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// An empty or NULL list is stored as it is, also of a Go type whose values the
// column refuses.
func TestDynamicEmptyList(t *testing.T) {
	type str string
	for _, value := range []any{[]**int64{nil}, []**int64{}, []str{}, [][]str{{}}} {
		col, err := ColumnByType([]byte("Dynamic"), 0, false, false, "UTC")
		require.NoError(t, err)
		require.NoError(t, col.AppendAny(value), "%T", value)
		require.Equal(t, 1, col.NumRow())

		list, err := ColumnByType([]byte("Variant(Array(Dynamic), Int64)"), 0, false, false, "UTC")
		require.NoError(t, err)
		require.NoError(t, list.AppendAny([]any{value}), "%T", value)
		assert.Len(t, list.RowAny(0), 1)
	}
}
