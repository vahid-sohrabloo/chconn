package format_test

import (
	"bytes"
	"io"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/vahid-sohrabloo/chconn/v3/column"
	"github.com/vahid-sohrabloo/chconn/v3/format"
)

// A block of no rows holds only the names and types of its columns, also of
// types with a serialization prefix.
func TestNativeEmptyBlockWithPrefix(t *testing.T) {
	const chType = "LowCardinality(String)"
	newColumn := func(rows int) *column.LowCardinality[string] {
		col := column.NewString().LowCardinality()
		col.SetName([]byte("lc"))
		col.SetType([]byte(chType))
		for range rows {
			col.Append("x")
		}
		return col
	}
	var empty bytes.Buffer
	require.NoError(t, format.NewNativeWriter(&empty).WriteBlock(newColumn(0)))
	assert.Equal(t, "\x01\x00\x02lc\x16"+chType, empty.String())

	var file bytes.Buffer
	w := format.NewNativeWriter(&file)
	for _, rows := range []int{2, 0, 1} {
		require.NoError(t, w.WriteBlock(newColumn(rows)))
	}
	data := file.Bytes()
	reader := format.NewNativeReader()
	r := bytes.NewReader(data)
	for _, rows := range []int{2, 0, 1} {
		cols, err := reader.ReadBlock(r, nil)
		require.NoError(t, err)
		assert.Equal(t, rows, cols[0].NumRow())
	}
	_, err := reader.ReadBlock(r, nil)
	require.ErrorIs(t, err, io.EOF)

	r, into := bytes.NewReader(data), newColumn(0)
	for _, rows := range []int{2, 0, 1} {
		require.NoError(t, reader.ReadBlockInto(r, nil, into))
		assert.Equal(t, rows, into.NumRow())
	}

	br := format.OpenBytes(data)
	for _, rows := range []int{2, 0, 1} {
		_, cols, err := br.ReadBlock()
		require.NoError(t, err)
		assert.Equal(t, rows, cols[0].NumRow())
	}
}

// A value that could not be appended is an error of the block, not a lost row.
func TestNativeWriteBlockAppendError(t *testing.T) {
	col := column.NewDynamic()
	col.SetName([]byte("d"))
	col.SetType([]byte("Dynamic"))
	col.Append(int64(1))
	col.Append(struct{}{})
	require.Error(t, format.NewNativeWriter(io.Discard).WriteBlock(col))
}
