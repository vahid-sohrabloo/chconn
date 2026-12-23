package column

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

type pointerCycle *pointerCycle

func TestJSONPointerCycles(t *testing.T) {
	var v any
	v = &v
	var p pointerCycle
	p = &p
	for _, chType := range []string{"JSON", "JSON(A.X Nullable(Int64))", "JSON(A Dynamic)", "JSON(A Int64)"} {
		for _, value := range []any{
			struct{ A any }{v}, map[string]any{"A": v}, struct{ A pointerCycle }{p}, map[string]any{"A": p},
		} {
			done := make(chan error, 1)
			go func() { done <- typedJSON(t, chType).AppendAny(value) }()
			select {
			case err := <-done:
				require.Error(t, err, chType)
			case <-time.After(5 * time.Second):
				t.Fatalf("%s: append of %T does not return", chType, value)
			}
		}
	}
	for _, chType := range []string{"JSON", "JSON(max_dynamic_paths=0)"} {
		src, col := typedJSON(t, chType), typedJSON(t, chType)
		require.NoError(t, src.AppendAny(map[string]any{"A": int64(1)}))
		roundTripDynamicJSON(t, src, col)
		var dest pointerCycle
		require.Error(t, col.Scan(0, &dest), chType)
		var field struct{ A pointerCycle }
		require.Error(t, col.Scan(0, &field), chType)
		for _, dest := range []any{
			(*any)(nil), (*string)(nil), (*[]byte)(nil), (*map[string]any)(nil), (**map[string]any)(nil), (*struct{})(nil), nil,
		} {
			require.Error(t, col.Scan(0, dest), "%T", dest)
		}
	}
}
