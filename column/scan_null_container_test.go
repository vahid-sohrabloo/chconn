package column

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A NULL in a Tuple or Map is a nil in a []any and in a map[string]any.
func TestScanNullInTupleAndMap(t *testing.T) {
	for _, chType := range []string{"Nullable(Nothing)", "Variant(String, UInt64)", "Dynamic"} {
		t.Run(chType, func(t *testing.T) {
			tuple := kindsColumn(t, kindsCase{chType: "Tuple(" + chType + ", Int64)"}, []any{[]any{nil, int64(1)}})
			var list []any
			require.NoError(t, tuple.Scan(0, &list))
			assert.Equal(t, []any{nil, int64(1)}, list)

			col := kindsColumn(t, kindsCase{chType: "Map(String, " + chType + ")"}, []any{map[string]any{"a": nil}})
			var m map[string]any
			require.NoError(t, col.Scan(0, &m))
			assert.Equal(t, map[string]any{"a": nil}, m)
		})
	}
}
