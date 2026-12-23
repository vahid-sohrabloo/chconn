package column

import (
	"slices"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Run with -race: reading rows just appended must not change the column.
func TestAppendedDynamicConcurrentReads(t *testing.T) {
	d, j := NewDynamic(), NewJSON()
	want := make([]any, 0, 300)
	for i := range 100 {
		want = append(want, int64(i), "x", nil)
	}
	for _, v := range want {
		require.NoError(t, d.AppendAny(v))
		require.NoError(t, j.AppendAny(map[string]any{"a": v, "b": map[string]any{"c": v}}))
	}
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			for i, v := range slices.Backward(want) {
				assert.Equal(t, v, d.RowAny(i))
				d.ToJSON(i, false, nil)
				j.RowAny(i)
				j.ToJSON(i, false, nil)
			}
			assert.Equal(t, want, d.Data())
		})
	}
	wg.Wait()
}

func TestAppendedDynamicRowsAfterRemoval(t *testing.T) {
	d := NewDynamic()
	fill := func() {
		d.Reset()
		for _, v := range []any{"a", int64(1), nil, "b", int64(2), "c", nil, int64(3)} {
			require.NoError(t, d.AppendAny(v))
		}
	}
	fill()
	d.Remove(4)
	require.NoError(t, d.AppendAny("d"))
	assert.Equal(t, []any{"a", int64(1), nil, "b", "d"}, d.Data())
	fill()
	d.DeleteFunc(func(row int) bool { return row == 0 || row == 2 || row == 4 })
	require.NoError(t, d.AppendAny("d"))
	assert.Equal(t, []any{int64(1), "b", "c", nil, int64(3), "d"}, d.Data())
	fill()
	d.Delete(1, 4)
	assert.Equal(t, []any{"a", int64(2), "c", nil, int64(3)}, d.Data())
}
