package format

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/vahid-sohrabloo/chconn/v3/column"
)

// A row that a column refuses is in none of them.
func TestAppendRefusedRow(t *testing.T) {
	var buf bytes.Buffer
	w := NewNativeWriter(&buf)
	require.NoError(t, w.SetColumns([]column.ColumnHeader{
		{Name: []byte("a"), ChType: []byte("UInt64")}, {Name: []byte("b"), ChType: []byte("UInt64")},
	}))
	require.NoError(t, w.Append(uint64(1), uint64(1)))
	require.ErrorContains(t, w.Append(uint64(2), "x"), `"b"`)
	require.NoError(t, w.Append(uint64(3), uint64(3)))
	require.NoError(t, w.Flush())

	// What was appended to one of the columns stays.
	a := w.Columns()[0].(*column.Base[uint64])
	a.AppendMulti(7, 8)
	require.Error(t, w.Append(uint64(9), "x"))
	require.Equal(t, []uint64{7, 8}, a.Data())
}
