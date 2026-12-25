package column

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// A Scan that fails leaves a pointer as it was, wherever the path is.
func TestJSONScanFailedKeepsPointer(t *testing.T) {
	for _, chType := range []string{"JSON", "JSON(max_dynamic_paths=0)", "JSON(a Nullable(Float64))"} {
		src, dst := typedJSON(t, chType), typedJSON(t, chType)
		require.NoError(t, src.AppendAny(map[string]any{"a": 1.5}), chType)
		roundTripDynamicJSON(t, src, dst)
		old := 7
		got := struct {
			A *int `json:"a"`
		}{&old}
		require.Error(t, dst.Scan(0, &got), chType)
		require.Same(t, &old, got.A, chType)
		require.Equal(t, 7, old, chType)
	}
}
