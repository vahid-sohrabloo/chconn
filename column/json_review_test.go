package column

import (
	"bytes"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/vahid-sohrabloo/chconn/v3/internal/readerwriter"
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

// A refused value leaves the types that the header has named.
func TestDynamicRefusedAfterHeader(t *testing.T) {
	for _, read := range []bool{true, false} {
		d := NewDynamic()
		require.NoError(t, d.AppendAny(int64(11)))
		if read {
			dst := NewDynamic()
			roundTripDynamicJSON(t, d, dst)
			d = dst
		}
		require.NoError(t, d.AppendAny(2.5))
		d.Delete(1, 2)
		list := NewArrayBase(d)
		d.HeaderWriter(readerwriter.NewWriter())
		refused := []any{"new", func() {}}
		if read {
			refused = []any{int64(9), "new", func() {}}
		}
		require.Error(t, list.AppendAny(refused))
		require.Equal(t, 1, d.NumRow())
		_, err := d.WriteTo(&bytes.Buffer{})
		require.NoError(t, err, "read %v", read)
	}
}

// After a refused object, a JSON with no rows takes text again.
func TestVariantAfterRefusedJSON(t *testing.T) {
	list := typedJSON(t, "JSON(A Int64)").Array()
	v := NewVariant(list, NewString().Array(), New[int64]())
	require.NoError(t, v.AppendAny(int64(1)))
	require.Error(t, v.AppendAny([]any{map[string]any{"A": int64(1)}, map[string]any{"A": "bad"}}))
	require.NoError(t, v.AppendAny([]any{`{"A":2}`}))
	require.Equal(t, 1, list.NumRow())
}
