package column

import (
	"bytes"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/vahid-sohrabloo/chconn/v3/internal/readerwriter"
)

// Two Go types of one column type share a column, and the header lists it once.
func TestDynamicWritesTwoGoTypesOfOneColumn(t *testing.T) {
	type named int64
	d := NewDynamic()
	require.NoError(t, d.AppendAny(int64(1)))
	require.NoError(t, d.AppendAny(named(2)))
	require.NoError(t, d.AppendAny("a"))

	d.HeaderWriter(readerwriter.NewWriter())
	_, err := d.WriteTo(&bytes.Buffer{})
	require.NoError(t, err)

	d.Delete(0, 1)
	require.Equal(t, 2, d.NumRow())
	for _, col := range d.appendMembers() {
		assert.Equal(t, 1, col.NumRow())
	}
}

// Rows of two Go types in one column keep their values after deletes and appends.
func TestDynamicTwoGoTypesOfOneColumnAfterDeletes(t *testing.T) {
	type named int64
	values := []any{int64(0), named(1), "2", int64(3), nil, named(5), int64(6), named(7)}
	for name, tc := range map[string]struct {
		del  func(d *Dynamic)
		want []any
	}{
		"Delete": {func(d *Dynamic) { d.Delete(1, 4) }, []any{int64(0), nil, int64(5), int64(6), int64(7)}},
		"DeleteFunc": {
			func(d *Dynamic) { d.DeleteFunc(func(row int) bool { return row%3 == 0 }) },
			[]any{int64(1), "2", nil, int64(5), int64(7)},
		},
		"Remove": {func(d *Dynamic) { d.Remove(4) }, []any{int64(0), int64(1), "2", int64(3)}},
		"batch": {func(d *Dynamic) {
			d.startBatchDelete()
			d.batchDeleteKeep(1, 2)
			d.batchDeleteKeep(5, 7)
			d.endBatchDelete()
		}, []any{int64(1), int64(5), int64(6)}},
	} {
		d := NewDynamic()
		for _, v := range values {
			require.NoError(t, d.AppendAny(v), name)
		}
		tc.del(d)
		require.NoError(t, d.AppendAny(named(8)), name)
		require.NoError(t, d.AppendAny(int64(9)), name)
		want := slices.Concat(tc.want, []any{int64(8), int64(9)})
		check := func() {
			require.Equal(t, len(want), d.NumRow(), name)
			for i := range want {
				require.Equal(t, want[i], d.RowAny(i), "%s row %d", name, i)
			}
		}
		check()
		d.HeaderWriter(readerwriter.NewWriter()) // makes the member order
		_, err := d.WriteTo(&bytes.Buffer{})
		require.NoError(t, err, name)
		check()
	}
}
